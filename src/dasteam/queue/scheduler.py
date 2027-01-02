# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Pure, I/O-free scheduling core for `queue` (decomposed 4-stage planner + History + Accounts).

Core invariants:
- Online measured memory distribution learning (typical median + upper tail); a declared `mem_gib`
  can only lower the reservation
- Statistical memory admission: expected growth adds linearly, tail variance adds in quadrature
  across key families and linearly within one (shards of a family peak together)
- Shards of (approved) `high` jobs before those of any other class, whichever the team; within
  `high`, and among `medium` and `low` together, hierarchical weighted fair-share (team ->
  priority class [6:3:1] -> member) with overrun penalty
- Starvation aging, priority-scoped aged holds (never blocking higher priority), EASY shadow-time
  backfilling on unclamped deficits, and per-tick start pacing
- Job-cap draining (higher class waiting stops lower class from starting new shards)
- Exclusive draining (an approved exclusive shard waiting stops its own and lower classes from
  starting new shards on the hosts that may run it, so its host empties; remote workers continue)
- Write-set conflict locking in each landing tree (one job's tree on one worker) + named
  resource pools (including `exclusive`, whose shards run alone on their host and
  wait for an architect's approval while their job's `approval` is `pending`)
- A `high` job is scheduled as `medium` until an architect approves it (`effective_prio`); one
  admitted while the queue was busy (`busy_admission = admitted`) starts nothing until then
- Priority-aware memory pressure victim selection & per-shard runaway cap
- Placement per shard, queue-aware: each tick every ready shard not bound goes to the host where
  it would finish first, start = max(drain, ready, memory) plus its predicted duration there;
  drain is the core-seconds ahead of it on that host (running, bound, and placed earlier in the
  tick, in stage 3's order) over the host's cores, ready the time until the build outputs it needs
  are there, and memory the first predicted end at which admission accepts its memory there; an
  exact tie goes to the host with more free cores. It is placed again each tick, of a
  long backlog in one of `PLACED_WITHIN` plans at least, until it starts. Every job has a
  commit and every shard lies in its job's repositories (submit refuses any other,
  `checks.submit_refusals`); every shard runs on a worker in a checkout of its job's commit, but an
  apply row, which runs in the submitter's workspace.
- Build outputs per host (a job's `build_hosts` rows, `build_outputs`): a shard placed
  where the outputs of the builds before it are not waits (`host-build`) while they are built
  there, and ages and holds room meanwhile like any other; `PlanResult.host_builds` asks for each
  once per (job, build, host), and the build's instance row `B@H` (`instance_of`), bound to H,
  runs it there like any shard, as old as the oldest shard that waits for it. A build whose own
  run made no outputs is not needed by an `always` shard after it, and runs nowhere again
  (`builds_without_outputs`). Whatever a plan predicted, the dispatcher starts no shard on a host
  that lacks outputs it needs (`builds_not_there`)
- Capabilities: a shard is placed only on a host whose capabilities (the installed software its
  probes found, `capabilities.py`) hold every name it `requires`; while no online host has them, it waits with the reason
  `needs:<names>` (`needs_reason`). A shard that requires nothing is placed as before
- Pin: a job that names a worker (`manifest["pin"]`) is placed only there, by the same filter (`ineligible_reason`); while
  that host is offline its shards wait (`pinned:<host>`), and while it may not run one whatever
  the load, with its reason there (`pinned:<host>:<reason>`)
"""

from __future__ import annotations

import bisect
import collections
import functools
import hashlib
import heapq
import itertools
import json
import math
import operator
import os
import re
import statistics
import sys
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, ClassVar, Collection, Iterable, Mapping, NamedTuple, Sequence

from ..config import QueueConfig, shard_cpu_cap
from .build_estimates import BuildRuns, Figures, build_runs, figures, inputs_of, is_build, work_p90_s
from .archive import build_key, first_estimate_s, names_tree, rooted, whole_root
from .capabilities import needs_reason
from .gittree import joined_identity
from .checkout import charge_key
from .manifest import derive, write_sets_overlap
from .mem_spread import FEW_MIN, KILL_OWN, W_ALL, W_CMD, W_FAM, Fit, MemSpread, kill_widens, rows_version, run_id
from .private_typicals import PrivateTypicals
from .workload_model import model_profile

PRIO_RANK = {"high": 0, "medium": 1, "low": 2}


def effective_prio(job: dict[str, Any]) -> str:
    """The class a job is scheduled in. `high` needs an architect's approval: while it is pending,
    after a denial, or once it lapsed, the job runs as `medium`. A job without a recorded approval keeps its class."""
    prio = str(job.get("prio") or "medium")
    if prio == "high" and job.get("approval") in ("pending", "denied", "lapsed"):
        return "medium"
    return prio
TERMINAL_SHARD_STATES = frozenset({"done", "failed", "skipped", "cancelled"})
# The states of a shard whose current attempt has started (a requeued one is `ready` or `pending`)
STARTED_SHARD_STATES = frozenset({"running", "done", "failed", "cancelled"})
# Where a write set lands: one checkout on one host, `(checkout_key, host)`; None for a candidate
# not placed yet. Writes exclude each other only there: paths in different checkouts, or on
# different hosts, are not the same files.
WriteScope = tuple[str, str] | None


def _write_sets_conflict(
    scope_a: WriteScope, writes_a: list[str], scope_b: WriteScope, writes_b: list[str],
) -> bool:
    """Whether two declared write sets name files in the same landing tree."""
    return scope_a is not None and scope_a == scope_b and write_sets_overlap(writes_a, writes_b)


def _files_conflict(
    cand: CandidateShard, scope: WriteScope, r: RunningShardView,
    cand_upstream: list[str] = (),
) -> bool:
    """Whether `r`, which runs, keeps `cand` from starting where it would write and read in `scope`:
    both write one path, one is a build that writes what the other reads (`fetched_before`), or
    one is a fetch that replaces outputs of a build the other comes after (`upstream_outputs`)."""
    host = None if scope is None else scope[1]
    writes, reads = cand.writes_on(host), cand.reads_on(host)
    return bool(
        (writes and r.writes and _write_sets_conflict(scope, writes, r.write_scope(), r.writes))
        or (cand.is_build and r.reads and _write_sets_conflict(scope, writes, r.write_scope(), r.reads))
        or (reads and r.is_build and _write_sets_conflict(scope, reads, r.write_scope(), r.writes))
        or (cand.is_fetch and r.upstream_reads and _write_sets_conflict(scope, writes, r.write_scope(), r.upstream_reads))
        or (cand_upstream and r.is_fetch and _write_sets_conflict(scope, cand_upstream, r.write_scope(), r.writes)))


# A shard row's `attempt_host` of an attempt on a worker is this prefix and the worker's name (a
# record from before every shard ran on a worker has the dispatcher's host name alone).
REMOTE_HOST_PREFIX = "worker:"


def run_host(attempt_host: str | None) -> str:
    """The worker a shard row's attempt runs or ran on, from its `attempt_host` (an old record's
    host name as it is)."""
    return str(attempt_host or "").removeprefix(REMOTE_HOST_PREFIX)


MEMORY_KILL_EXIT = 3
# A command whose last `KILLED_RUNS` runs were each ended by memory at a size above the room of any
# host is not tried (`_Plan._drop_too_large`) while the newest of them is younger than
# `KILLED_RUNS_AGE_S`: a refused command records no run, so without the age one that needs less by now
# would be refused for as long as those runs are in the history. A run that ended by itself above that
# room says the opposite: room is what admission gives, and a host may hold somewhat more.
KILLED_RUNS = 3
KILLED_RUNS_AGE_S = 12 * 3600.0
TIMEOUT_EXIT = 124
# An attempt that could not use its checkout (the fetch or preparation failed, the checkout is
# gone): EX_UNAVAILABLE.
TREE_UNUSABLE_EXIT = 69
# An attempt whose run spec still names a path in the submitter's workspace after rewrite:
# no worker's checkout can run it (`rewrite.RewriteError`). EX_DATAERR.
TREE_REWRITE_EXIT = 65
# An attempt whose job relies on build outputs another job's build left in a checkout here (rows
# `via` `key`) that no checkout holds any more: a miss, the outputs are built here (`checkouts.KeysGone`).
KEYS_GONE_EXIT = 68
# Queue cgroup reclaim rates that, together in one tick, count as reclaim thrash.
THRASH_REFAULT_MIB_S = 40.0
THRASH_SCAN_MIB_S = 100.0
# CPU throttling of the queue cgroup is judged on an exponential average of the throttled cores per
# tick, not on one tick: admission fills the machine to cpu.max, so a burst of one 100 ms period
# over the quota is the normal state of a full machine. The weight is chosen so that a sustained
# throttle of 1 core enters within 4 ticks (1 - 0.75^3 = 0.58 >= 0.5) and, from a steady state,
# leaves within 5 ticks after it stops (0.75^5 = 0.24 < 0.25); a weight of 0.2 would take 7 ticks
# to leave. A single tick enters only for a burst of THROTTLE_ENTER_CORES / THROTTLE_EMA_WEIGHT
# (2 cores) or more. Two thresholds give the hysteresis: between them the state is kept.
THROTTLE_EMA_WEIGHT = 0.25
THROTTLE_ENTER_CORES = 0.5
THROTTLE_LEAVE_CORES = 0.25

# A doubt run (`PlanEstimate.doubted`) of a command with runs reserves this many times its largest.
DOUBT_OWN_FACTOR = 1.5
# Its memory cap: this many times its reservation, and at least this much above it.
DOUBT_CAP_FACTOR = 2.0
DOUBT_CAP_ROOM_GIB = 4.0
# How many of the last runs are looked through for those of builds, or of other shards (`_kind_p90`).
KIND_SCAN = 10_000

# The shards waiting for memory that `PlanResult.mem_waits` names, at most.
MEM_WAITS_MAX = 50

# The reasons a shard waits for that room held for it would end (`_Plan._aged_hold`).
ROOM_WAITS = ("cpu", "mem", "writes", "outputs-read")
# Those it holds room for (`_Plan._aged_hold`): these, and builds that are not on its host yet. Not
# `outputs-written`: that shard waits for a build that goes before it, which the room held would refuse.
HOLD_WAITS = (*ROOM_WAITS, "host-build")
# How long a holder waits on its host before it may start on another one (`_Plan._start_elsewhere`).
# Most holders start within seconds: a move before that gives away the room already freed for them.
HOLD_HOST_S = 300.0
# The reasons a pinned shard waits for cores or memory on its host (`PlanResult.pin_waits`); `pace`
# is one of them, as the host then starts others.
PIN_WAITS = ("cpu", "mem", "aged-hold", "pace")

# Error-line extractor tuned to skip common false positives ('0 failed', '0 errors', '... ok')
ERROR_RE = re.compile(r"\b(error|fail(?:ed|ure)?|panic|exception|traceback|abort(?:ed)?|killed|fatal)\b", re.I)
BENIGN_RE = re.compile(
    r"(\b0\s+(?:errors?|failed|failures?)\b|\bok\s*$|\bpassed\b|warning:\s+.*error)", re.I
)


# ------------------------------------------------------------------
# Online Resource History Learner
# ------------------------------------------------------------------

# The source of a private profile made of a workload's few own runs (`History.private_admission_profile`).
WORKLOAD_LEVEL = "workload"


def declared_mem_gib(typical: float, upper: float, source: str, declared: Any) -> tuple[float, float, str]:
    """A shard's (typical, upper, source) memory after its declared `mem_gib`, if any: a measured
    estimate (`source` `exact`, `workload`, `family` or `model`) is capped by the declaration; any other
    (`global-dist`, `cold-default`) is replaced by it. The floors of the estimate come before, so a
    declaration may go below them."""
    if declared is None:
        return typical, upper, source
    decl = float(declared)
    measured = source.startswith(("exact", WORKLOAD_LEVEL, "family", "model"))
    if measured and upper <= decl:
        return typical, upper, source
    return (min(typical, decl) if measured else decl), decl, "declared"


# A shard's part of `mapped_tree_charge`: (checkout, expected GiB, resident GiB).
MappedPart = tuple[str | None, float | None, float]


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


def candidate_mapped(cand: "CandidateShard", *, worker: str | None) -> tuple[str | None, float | None, float]:
    """The candidate's part of `mapped_tree_charge` on `worker`. On a worker a job runs in its
    own checkout and maps its own copy, so its checkout does not share a charge with another
    job; a running shard there is charged under the same key (`running_charge`)."""
    est = cand.est_on(worker)
    if est.mapped_gib is None or not est.checkout:
        return (None, None, 0.0)
    return (f"{cand.job_id}:{est.checkout}", float(est.mapped_gib), 0.0)


def running_charge(
    est: "PlanEstimate", job_id: str, *, resident: float,
) -> tuple[str | None, float | None, float]:
    """A running shard's `(checkout, expected mapped, resident mapped)` from the estimate recorded
    at its start, its key its job's own checkout (`candidate_mapped`). No expected mapped: it stays
    on the combined reservation and adds no charge."""
    if est.mapped_gib is None or not est.checkout:
        return (None, None, 0.0)
    return (f"{job_id}:{est.checkout}", float(est.mapped_gib), max(0.0, float(resident)))


def _last(rows: Sequence[dict[str, Any]], keep: Callable[[dict[str, Any]], bool], n: int) -> list[dict[str, Any]]:
    """The last `n` of `rows` that `keep` takes, in their order; reads from the end until it has them."""
    out: list[dict[str, Any]] = []
    for r in reversed(rows):
        if keep(r):
            out.append(r)
            if len(out) >= n:
                break
    out.reverse()
    return out


def typical_wall_s(command: Sequence[float], family: Sequence[float]) -> float | None:
    """The median of the command's wall times, else of its family's (3 or more); None without them."""
    walls = command if command else family if len(family) >= 3 else None
    return None if walls is None else max(1.0, float(statistics.median(walls)))


class History:
    """Learns memory bounds, mean cores, and median wall durations from measured runs.

    Cost of a lookup: a tick estimates every waiting shard on every machine, so no lookup may read
    all runs of a command or family each time. What is derived from such a list (its last typical
    runs, its largest mapped size, its kill floor) is kept under the list's version (`_derived`),
    so it is read once per change of the list, however many shards ask.

    A run ended by a memory path (`censored`) gives a lower bound of its peak: it widens its
    command's spread (`mem_spread.py`) and stays out of the typical values (the median peak, the
    mean memory and cores). A run that failed otherwise is an ordinary run for memory. `cfg` gives the exceedance target of the reservations
    (`mem_exceed_target`) and the per-shard cap they stay under; None: the defaults."""

    def __init__(self, rows: list[dict[str, Any]] | None = None, cfg: QueueConfig | None = None) -> None:
        self.rows = list(rows or [])
        self.cfg = cfg if cfg is not None else QueueConfig()
        self.spread = MemSpread(self.cfg.mem_exceed_target)
        self._private = PrivateTypicals(self._exact_keys, self._row_levels, self._private_contribution)
        self.private_spread = MemSpread(
            self.cfg.mem_exceed_target, peak="private_peak_v1_gib", typicals=self._private_typicals)
        self._global_private: tuple[tuple[Any, ...], tuple[float, float, int, float] | None] | None = None
        self._checkout_cache: dict[str, str | None] = {}
        self._has_adjusted: bool | None = None
        self._global_sample_cache: dict[bool, list[dict[str, Any]]] = {}
        self._kind_p90s: dict[bool, float | None] = {}  # `_kind_p90`
        self._peaks: dict[str, tuple[tuple[Any, ...], float]] = {}  # key_exact -> (version, `mem_peak_gib`)
        # (family?, key) -> what -> (version of its runs, what was derived from them) (`_of_runs`)
        self._derived: dict[tuple[bool, str], dict[str, tuple[tuple[Any, ...], Any]]] = {}
        self._by_exact: dict[str, list[dict[str, Any]]] = {}
        self._by_family: dict[str, list[dict[str, Any]]] = {}
        self._built: collections.Counter[tuple[str, str]] = collections.Counter()  # `built_on`
        self._globals: tuple[Any, ...] | None = None  # the versions of the global fits, until `advance`
        for r in self.rows:
            self._count_build(r, 1)
            for key in self._exact_keys(r):
                self._by_exact.setdefault(key, []).append(r)
            self._by_family.setdefault(r["key_family"], []).append(r)

    def _count_build(self, r: dict[str, Any], n: int) -> None:
        """Count (`n` 1) or take back (-1) a run that entered or left the window for `built_on`."""
        if r.get("build_inputs") and r.get("worker") and int(r["exit_code"]) == 0:
            key = (r["worker"], r["build_inputs"])
            self._built[key] += n
            if not self._built[key]:
                del self._built[key]

    def built_on(self, worker: str | None, inputs: str | None) -> bool:
        """Whether a run of the window built what `inputs` names (`build_estimates.stamp_inputs`) on
        `worker`: one lookup in the runs held, no query."""
        return (worker, inputs) in self._built

    def _build_runs(self, spec: Mapping[str, Any]) -> tuple[BuildRuns, BuildRuns]:
        def derive(rows: list[dict[str, Any]]) -> BuildRuns:
            return build_runs(rows, TIMEOUT_EXIT)

        return (self._of_runs(False, spec["key_exact"], "build_runs", derive),
                self._of_runs(True, spec["key_family"], "build_runs", derive))

    def build_figures(self, spec: Mapping[str, Any], there: bool) -> Figures | None:
        """The seconds and cores of build `spec` where its outputs are `there`, or are not
        (`build_estimates.figures`); None without enough runs of that kind."""
        return figures(*self._build_runs(spec), there, spec["cores"])

    def build_p90_s(self, spec: Mapping[str, Any]) -> tuple[float, int] | None:
        """`build_estimates.work_p90_s` of build `spec`."""
        return work_p90_s(*self._build_runs(spec))

    def _of_runs(self, family: bool, key: str, what: str, derive: Callable[[list[dict[str, Any]]], Any]) -> Any:
        """`derive` of the runs of command `key` (or of family `key`), kept as `what` until a run of
        it is recorded or leaves the window: O(1) while none did. `derive` reads those runs alone and
        returns nothing mutable: every caller gets the kept value itself."""
        rows = (self._by_family if family else self._by_exact).get(key)
        if not rows:
            return derive([])
        version = rows_version(rows)
        kept = self._derived.setdefault((family, key), {})
        got = kept.get(what)
        if got is None or got[0] != version:
            got = kept[what] = (version, derive(rows))
        return got[1]

    def _memory_levels(self, profile: str | None, rec: Mapping[str, Any]) -> tuple[tuple[str, int], ...]:
        """The memory keys of a run or shard `rec` of `profile`, in the order they are asked, each with
        the measured runs it must have to be taken; the last is taken whatever it has. A tagged one
        of a profile whose shards are keyed by their workload from the first run
        (`QueueConfig.workload_enabled`) has its workload alone; of any other profile its workload
        from `FEW_MIN` measured runs on, until then its command. Untagged, without a profile (a
        stored apply row may carry its writer's tag), or with `workload_identity` off: its command.
        The only place that decides it, for shards (`memory_key`), for the filing of runs
        (`_exact_keys`) and for the typicals they are scored against (`PrivateTypicals`)."""
        command, workload = rec["key_exact"], rec.get("key_workload")
        if not workload or not self.cfg.workload_identity:
            return ((command, 1),)
        if self.cfg.workload_enabled(profile):
            return ((workload, 1),)
        return ((command, 1),) if profile is None else ((workload, FEW_MIN), (command, 1))

    def _row_levels(self, row: Mapping[str, Any]) -> tuple[tuple[str, int], ...]:
        """`_memory_levels` of a stored run (its family's profile, `model_profile`: it has no `profile`)."""
        return self._memory_levels(model_profile(row), row)

    def _exact_keys(self, row: dict[str, Any]) -> tuple[str, ...]:
        """The keys a run is filed under: its command, then its workload when that may be its memory key."""
        command, key = row["key_exact"], self._row_levels(row)[0][0]
        return (command,) if key == command else (command, key)

    def _measured(self, r: dict[str, Any]) -> bool:
        """Whether a run counts towards the measured runs of its workload: it has the size its
        reservation is made from, the private peak under private admission."""
        return self._private_contribution(r)[0] is not None if self.cfg.private_memory_admission else self._typical_row(r)

    def memory_key(self, spec: dict[str, Any]) -> str:
        """The key whose runs the memory of shard `spec` is planned by (`_memory_levels`). O(1) while
        no run of its workload was recorded or left the window."""
        *levels, (key, _) = self._memory_levels(spec.get("profile"), spec)
        for workload, least in levels:
            if self._of_runs(False, workload, "measured", lambda rows: len(_last(rows, self._measured, FEW_MIN))) >= least:
                return workload
        return key

    def shard_inputs_version(self, spec: dict[str, Any]) -> tuple[Any, ...]:
        """The version of the runs an estimate of `spec` is made from: `inputs_version` of its command,
        and of its workload where that is its memory key or becomes it with enough runs."""
        legacy = self.inputs_version(spec["key_exact"], spec["key_family"])
        memory = self._memory_levels(spec.get("profile"), spec)[0][0]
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
                self._count_build(r, -1)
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
            self._has_adjusted = None
            for k in gone_keys:
                self._peaks.pop(k, None)
                self._derived.pop((False, k), None)
            for k in dropped_families:
                self._derived.pop((True, k), None)
        appended: list[dict[str, Any]] = []
        for r in new_rows:
            if r["recorded_at"] < cutoff:
                continue
            self.rows.append(r)
            appended.append(r)
            self._count_build(r, 1)
            for key in self._exact_keys(r):
                self._by_exact.setdefault(key, []).append(r)
            self._by_family.setdefault(r["key_family"], []).append(r)
        if new_rows:
            self._has_adjusted = None
        if dropped_rows or appended:
            self._globals = None
            self._global_sample_cache.clear()
            self._kind_p90s.clear()
            self._private.advance(dropped_rows, appended)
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
        if self._globals is None:
            self._globals = (self._global_spread()[0], *(
                (self.private_spread.global_fit(self.rows, self._private_scored)[0],) if self.cfg.private_memory_admission else ()))
        return (*out, *self._globals)

    def rests_on(self, spec: dict[str, Any]) -> float | None:
        """What an estimate of `spec` just read from this history rests on beside what
        `shard_inputs_version` names: the oldest run its private typicals were made from. While that run
        is held (`holds_from`) and the version is the same, reading it again gives the same, whatever the
        calibrator's margins: they move only the high peak, which is no reservation once there is a
        spread. None when it may rest on more: without a spread; of a command without runs of its own or
        enough of its family (the runs of all, `_global_samples`)."""
        key, command, family = self.memory_key(spec), spec["key_exact"], spec["key_family"]
        if self._global_spread()[1] is None or not all(self._recent(k, family, typical=True)[0] for k in {key, command}):
            return None
        return self.private_spread.oldest(key, command, family) if self.cfg.private_memory_admission else math.inf

    def holds_from(self, oldest: float) -> bool:
        """Whether the run `oldest` (`rests_on`) and all after it are in the window."""
        return oldest >= self._private.first

    @staticmethod
    def _censored(r: dict[str, Any]) -> bool:
        """Whether a run was ended by a memory path, its peak a lower bound: the dispatcher's
        `censored` (a cap kill, a kernel OOM kill, a cgroup OOM preemption, an eviction by the
        host or cgroup floor, thrash or PSI). A run that failed otherwise (its exit code, a
        timeout, a tool error) completed its peak: an ordinary run for memory."""
        return bool(r.get("censored"))

    def _kills(self, spec: dict[str, Any]) -> tuple[tuple[dict[str, Any], float, float], ...]:
        """The runs of the memory key of `spec` ended by a memory path, each with the size it
        reached (`anon_gib`) and the private size (`private_size`), kept under the version of its runs."""
        return self._of_runs(False, self.memory_key(spec), "kills", lambda rows: tuple(
            (r, float(r.get("anon_gib") or 0.0), self._kill_private_size(r)) for r in rows if self._censored(r)))

    def _kill_private_size(self, row: dict[str, Any]) -> float:
        """The size a run ended by a memory path reached, for the private reservation: its private
        peak where it has a private/mapped split, else its total size (an upper bound of its
        private size)."""
        private = self._private_peak(row)
        split = private is not None and self._adjusted_mapped(row) is not None
        return float(private) if split else float(row.get("anon_gib") or 0.0)  # type: ignore[arg-type]

    def last_kills(self, spec: dict[str, Any]) -> tuple[tuple[float, float], ...]:
        """`(recorded at, the GiB it had reached)` of the last `KILLED_RUNS` runs of this command, the
        oldest first, when each was ended by a memory path; else empty. One lookup for a command whose
        last run was not."""
        rows = self._by_exact.get(self.memory_key(spec))
        if not rows or not self._censored(rows[-1]) or len(rows) < KILLED_RUNS:
            return ()
        last = rows[-KILLED_RUNS:]
        return tuple((float(r["recorded_at"]), float(r.get("anon_gib") or 0.0)) for r in last) if all(map(self._censored, last)) else ()

    def censored_floor_gib(self, spec: dict[str, Any]) -> float:
        """The largest size a run of this command reached when a memory path ended it: a lower
        bound of its peak, which floors the combined reservation. A kill for the pressure of its
        host below the bound of its command or family is not one (`mem_spread.kill_widens`)."""
        bound = self._key_bound(self.memory_key(spec), spec["key_exact"], spec["key_family"], private=False)
        return max((size for r, size, _ in self._kills(spec) if kill_widens(r, size, bound)), default=0.0)

    def censored_private_floor_gib(self, spec: dict[str, Any]) -> float:
        """The private floor from this command's runs ended by a memory path: the largest of
        their private peaks, where a run has a private/mapped split, and of their total sizes,
        where it has none (the total it reached is an upper bound on its private size). A kill
        for the pressure of its host below the private bound of its command or family is not one."""
        bound = self._key_bound(self.memory_key(spec), spec["key_exact"], spec["key_family"], private=True)
        return max((size for r, _, size in self._kills(spec) if kill_widens(r, size, bound)), default=0.0)

    def _key_bound(self, key: str, command: str, key_family: str, *, private: bool) -> float | None:
        """The bound of the command `command` or family `key_family` that caps the reservation of
        the memory key `key`, combined or private (`MemSpread.key_bound`): the one place that reads
        it, for the fit and for the floors of its kills."""
        spread, valid = ((self.private_spread, self._private_scored) if private
                         else (self.spread, self._valid_memory_sample))
        return spread.key_bound(key, command, key_family, self._by_exact.get(command),
                                self._by_family.get(key_family), valid)

    def _global_spread(self) -> tuple[tuple[Any, ...], Fit | None]:
        return self.spread.global_fit(self.rows, self._valid_memory_sample)

    def _family_spread(self, key_family: str) -> tuple[tuple[Any, ...], Fit | None]:
        global_fit = self._global_spread()
        if global_fit[1] is None:
            return global_fit
        return self.spread.family_fit(key_family, self._by_family.get(key_family), global_fit, self._valid_memory_sample)

    def mem_spread(self, key_exact: str, key_family: str, command: str | None = None) -> Fit | None:
        """The fitted spread of this command's peaks above their planned typical (`mem_spread.py`:
        its own runs shrunk to its family's, the family's to the global one), capped by the bound
        of its `command` (the command itself when None) or family; None while the global fit has
        too few scored runs. O(1) while none of its inputs changed."""
        family = self._family_spread(key_family)
        if family[1] is None:
            return None
        bound = self._key_bound(key_exact, key_exact if command is None else command, key_family, private=False)
        return self.spread.command_fit(key_exact, self._by_exact.get(key_exact), family, self._valid_memory_sample,
                                       bound)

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
        f = self.mem_spread(key_exact, key_family, cap_key)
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
        noop = (r.get("work_done") is not None and r.get("work_done") == 0 and r.get("exit_code") == 0
                and not self._censored(r))
        return self._valid_mem_row(r) and not noop

    def _typical_row(self, r: dict[str, Any]) -> bool:
        """A run its command's typical values are measured on: a valid one not ended by a memory
        path (whose measurements stop at the kill)."""
        return self._valid_memory_sample(r) and not self._censored(r)

    def _global_samples(self, *, typical: bool) -> list[dict[str, Any]]:
        """The history's last 200 valid memory samples, or only those not ended by a memory path."""
        got = self._global_sample_cache.get(typical)
        if got is None:
            keep = self._typical_row if typical else self._valid_memory_sample
            got = self._global_sample_cache[typical] = _last(self.rows, keep, 200)
        return got

    def _last_peaks(self, family: bool, key: str, typical: bool, working_set: bool = False) -> tuple[float, ...]:
        """The sorted peaks of the last 20 valid memory samples of command (or family) `key`; with
        `typical`, of its last 20 typical runs; with `working_set`, each as `_working_set_gib`."""
        keep = self._typical_row if typical else self._valid_memory_sample
        size = self._working_set_gib if working_set else (lambda r: float(r["anon_gib"]))
        what = "typical_peaks" if typical else "peaks"
        return self._of_runs(family, key, f"{what}_working_set" if working_set else what,
                             lambda rows: tuple(sorted(size(r) for r in _last(rows, keep, 20))))

    def _working_set_gib(self, r: dict[str, Any]) -> float:
        """What the kernel counted against a run's cgroup limit (`memory.max`): its private memory
        and the file pages its processes mapped, the working set that cannot be evicted. A run with
        a private/mapped split has the larger of that sum and its peak (`anon_gib`, which holds the
        mapped pages when the peak was the processes' resident size); a run without one, its peak."""
        peak = float(r["anon_gib"])
        private, mapped = self._private_peak(r), self._adjusted_mapped(r)
        return peak if private is None or mapped is None else max(peak, private + mapped)

    def _last_means(self, family: bool, key: str) -> tuple[int, tuple[float, ...]]:
        """Of the last 20 typical runs of command (or family) `key`: how many there are, and the
        time-averaged memory of those that measured it."""
        def derive(rows: list[dict[str, Any]]) -> tuple[int, tuple[float, ...]]:
            last = _last(rows, self._typical_row, 20)
            return len(last), tuple(float(r["mean_gib"]) for r in last if r.get("mean_gib") is not None)

        return self._of_runs(family, key, "means", derive)

    def _recent(self, key_exact: str, key_family: str, *, typical: bool = False,
                working_set: bool = False) -> tuple[tuple[float, ...], str]:
        """Sorted peaks of the last runs of this command, else of its family (3 or more); with
        `typical`, of the runs not ended by a memory path only (`_typical_row`); with `working_set`,
        each as `_working_set_gib`."""
        exact = self._last_peaks(False, key_exact, typical, working_set)
        if exact:
            return exact, f"exact({len(exact)})"
        fam = self._last_peaks(True, key_family, typical, working_set)
        if len(fam) >= 3:
            return fam, f"family({len(fam)})"
        return (), ""

    def mem_peak_gib(self, key_exact: str, key_family: str) -> tuple[float, str]:
        """The largest recent working set (`_working_set_gib`; with a margin while there are few
        runs): what kill thresholds are measured against. The reservation does not read it
        (`mem_bound_gib`, the spreads); it reads only the cap made from it, as the most it may take."""
        peaks, source = self._recent(key_exact, key_family, working_set=True)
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

        valid = self._global_samples(typical=False)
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
            valid = self._global_samples(typical=True)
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

    def _own_runs(self, rows: list[dict[str, Any]]) -> tuple[int, bool, float]:
        """Of a key's last `W_CMD` valid memory samples: how many are scored (`mem_spread.scored`),
        whether one was killed at its own limit (or for a cause its row does not tell), and the
        largest size. A kill for the pressure of its host says nothing of the key."""
        last = _last(rows, self._valid_memory_sample, W_CMD)
        return (sum(r.get("typ_gib") is not None for r in last), any(r.get("censored") == KILL_OWN for r in last),
                max((float(r["anon_gib"]) for r in last), default=0.0))

    def _kind_p90(self, build: bool) -> float | None:
        """The 90th percentile of the peaks of the last 200 typical runs of builds (`build`), or of
        other shards, among the last `KIND_SCAN` runs: a build's row tells whether its outputs were
        there (`outputs_there`). Of all shards with fewer than 20 of the kind; None with fewer than
        20 of all. Once per change of the history."""
        if build not in self._kind_p90s:
            kind = _last(self.rows[-KIND_SCAN:],
                         lambda r: (r.get("outputs_there") is not None) == build and self._typical_row(r), 200)
            runs = kind if len(kind) >= 20 else self._global_samples(typical=True)
            vals = sorted(float(r["anon_gib"]) for r in runs)
            self._kind_p90s[build] = (
                round(vals[min(len(vals) - 1, math.ceil(0.90 * len(vals)) - 1)], 3) if len(vals) >= 20 else None)
        return self._kind_p90s[build]

    def doubt_size_gib(self, spec: dict[str, Any]) -> float | None:
        """The size a doubt run of `spec` reserves, if its typical peak is not above it
        (`PlanEstimate.doubted`): `DOUBT_OWN_FACTOR` times the largest of its own runs, without one
        the p90 of its kind (`_kind_p90`). None when its memory key is not young: it has `FEW_MIN`
        scored runs, or a kill at its own limit, or the bound of its command or family caps it; and
        for a declared `mem_gib`, with `mem_doubt` off, and while there is no spread. O(1) while no
        run was recorded."""
        if not self.cfg.mem_doubt or spec.get("mem_gib") is not None:
            return None
        key = self.memory_key(spec)
        scored, killed, largest = self._of_runs(False, key, "own_runs", self._own_runs)
        if killed or scored >= FEW_MIN:
            return None
        fit = self.mem_spread(key, spec["key_family"], spec["key_exact"])
        if fit is None or fit.cap_gib is not None:
            return None
        return DOUBT_OWN_FACTOR * largest if largest > 0.0 else self._kind_p90(is_build(spec))

    def mem_mean_gib(self, key_exact: str, key_family: str) -> float | None:
        """The memory a run of this command holds averaged over its time (median of the recent
        runs that measured it, 3 or more), or None. A command at its peak only briefly has a
        mean far below it; a steady one has a mean close to it."""
        n, means = self._last_means(False, key_exact)
        if not n:
            _, means = self._last_means(True, key_family)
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

    def _private_contribution(self, r: dict[str, Any]) -> tuple[float | None, bool]:
        """The peak and adjusted-mapped bit this row adds to the private typicals of later rows.

        A row that is not a valid sample, a censored peak, and a source other than
        adjusted or sampled-only add nothing."""
        if not self._valid_memory_sample(r):
            return None, False
        peak = None if self._censored(r) else self._private_peak(r)
        return peak, self._adjusted_mapped(r) is not None

    def _private_typicals(self) -> PrivateTypicals:
        """The private typical of each run held (`MemSpread`'s score baseline), built at the first use."""
        if not self._private.built:
            self._private.build(self.rows)
        return self._private

    def _private_spread(self, key_exact: str, key_family: str, command: str | None = None) -> Fit | None:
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
        bound = self._key_bound(key_exact, key_exact if command is None else command, key_family, private=True)
        return self.private_spread.command_fit(
            key_exact, self._by_exact.get(key_exact), family, self._private_scored, bound)

    def _level_private(self, rows: list[dict[str, Any]]) -> tuple[tuple[float, ...], float] | None:
        """The last 20 non-censored private peaks of one level and that level's largest adjusted
        mapped size, or None when the level has no adjusted mapped figure or no such peak."""
        mapped = max((m for r in rows if (m := self._adjusted_mapped(r)) is not None and self._valid_memory_sample(r)),
                     default=None)
        if mapped is None:
            return None
        peaks = _last(rows, lambda r: self._private_peak(r) is not None and self._typical_row(r), 20)
        if not peaks:
            return None
        return tuple(float(self._private_peak(r)) for r in peaks), mapped  # type: ignore[arg-type]

    def _family_private_p99(self, rows: list[dict[str, Any]]) -> float | None:
        """Nearest-rank p99 of the raw valid uncensored private peaks in the latest `W_FAM`
        such samples of a family, or None when none exist."""
        peaks = [
            float(peak)
            for r in _last(rows, lambda r: self._private_peak(r) is not None and self._typical_row(r), W_FAM)
            if (peak := self._private_peak(r)) is not None
        ]
        if not peaks:
            return None
        peaks.sort()
        return round(peaks[min(len(peaks) - 1, math.ceil(0.99 * len(peaks)) - 1)], 3)

    def family_private_p99_gib(self, spec: Mapping[str, Any]) -> float | None:
        """Cached nearest-rank p99 of raw valid uncensored private peaks in the latest `W_FAM`
        such samples of `spec`'s family, or None when none exist."""
        return self._of_runs(True, spec["key_family"], "family_private_p99", self._family_private_p99)

    def _own_private_level(self, spec: dict[str, Any]) -> tuple[tuple[float, ...], float] | None:
        """`_level_private` of the workload of `spec` while it has too few runs to be the memory key
        (`_memory_levels`); None for a shard whose memory key is not decided by that."""
        workload, least = self._memory_levels(spec.get("profile"), spec)[0]
        return self._of_runs(False, workload, "level_private", self._level_private) if least > 1 else None

    def _global_private_level(self) -> tuple[float, float, int, float] | None:
        """The global private level `(typical, p99, n, mapped)`: of the last `W_ALL` non-censored
        private peaks of all commands (rows the private spread scores, `_private_scored`), `n`
        of them, the median (floored at 0.25 GiB and rounded to 3 decimals, as a level's typical
        is), the 99th percentile (rounded to 3 decimals), and the largest adjusted mapped size
        of the rows read; None with fewer than three such peaks or no adjusted mapped figure
        among them.

        Read up to the run the global private fit was made at (`MemSpread.global_fit`) and
        kept under that fit's version, so it is made again with the fit, once per
        `GLOBAL_EVERY` runs recorded: a scan back from that run to its `W_ALL`-th peak."""
        version, global_fit = self.private_spread.global_fit(self.rows, self._private_scored)
        if global_fit is None:
            return None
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
        if mapped is None or len(peaks) < 3:
            level = None
        else:
            peaks.sort()
            typical = max(0.25, round(float(statistics.median(peaks)), 3))
            p99 = round(peaks[min(len(peaks) - 1, math.ceil(0.99 * len(peaks)) - 1)], 3)
            level = (typical, p99, len(peaks), mapped)
        self._global_private = (version, level)
        return level

    def shard_private_profile(self, spec: dict[str, Any]) -> tuple[float, float, str, float] | None:
        """`(typical, upper, source, mapped)` when private admission can reserve this shard,
        else None (keep today's combined reservation and add no tree charge).

        Off unless `private_memory_admission` is set. The profile itself is
        `private_admission_profile`."""
        if not self.cfg.private_memory_admission:
            return None
        return self.private_admission_profile(spec)

    def private_admission_profile(self, spec: dict[str, Any]) -> tuple[float, float, str, float] | None:
        """`(typical, upper, source, mapped)` for `spec`, whether or not admission uses it.

        The levels are ordered, exact > workload > family > global, and the first that qualifies is the
        command's, whether or not it has a completed run of its own. The private typical and
        the mapped expectation come from the same level: the command's own runs when those include an adjusted mapped figure, else its family's when the family
        has one and at least three private peaks, else the global level's
        (`_global_private_level`). For exact and family, the upper bound is that typical under
        the private spread (`_private_spread`): the same exceedance target as the combined
        reservation, with the order statistic only once the command's own window defines one.
        For family-only admission, that bound is also floored at the nearest-rank p99 of the
        latest `W_FAM` raw valid uncensored private peaks of the family (at most the shard's cap),
        cached by the family history version (`family_private_p99_gib`).
        Each past run is scored against the private typical that the exact or
        family rule would have planned from earlier peaks, not against the stored combined
        `typ_gib`. For global, the upper bound is `max(p99, 2.0)` over the `W_ALL`
        private-peak window (at most the shard's cap), rather than a within-command
        spread on the global median. No private spread fit, and the profile is None. The bound
        is at least the command's censored private floor (`censored_private_floor_gib`),
        whichever level qualifies.

        The workload level is for a command without such runs whose workload has some, though fewer
        than the `FEW_MIN` that make it the memory key: the upper bound is then the largest of their
        private peaks (at most the shard's cap), with no spread and no bound of the family."""
        key = self.memory_key(spec)
        exact = self._of_runs(False, key, "level_private", self._level_private)
        if exact is None and (own := self._own_private_level(spec)) is not None:
            peaks, mapped = own
            typical = max(0.25, round(float(statistics.median(peaks)), 3))
            cap = self.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
            upper = max(typical, min(round(max(peaks), 3), cap), self.censored_private_floor_gib(spec))
            return typical, upper, f"{WORKLOAD_LEVEL}({len(peaks)})", mapped
        family = None if exact is not None else self._of_runs(True, spec["key_family"], "level_private", self._level_private)
        if exact is not None or (family is not None and len(family[0]) >= 3):
            peaks, mapped = exact if exact is not None else family  # type: ignore[misc]
            typical = max(0.25, round(float(statistics.median(sorted(peaks))), 3))
            source = f"{'exact' if exact is not None else 'family'}({len(peaks)})"
        else:
            level = self._global_private_level()
            if level is None:
                return None
            typical, p99, n, mapped = level
            cap = self.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
            upper = max(typical, min(max(p99, 2.0), cap), self.censored_private_floor_gib(spec))
            return typical, upper, f"global({n})", mapped
        fit = self._private_spread(key, spec["key_family"], spec["key_exact"])
        if fit is None:
            return None
        cap = self.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
        reserved = max(typical, min(self.private_spread.reservation_gib(typical, fit), cap))
        if exact is None:
            family_p99 = self.family_private_p99_gib(spec)
            if family_p99 is not None:
                reserved = max(reserved, min(family_p99, cap))
        return typical, max(typical, round(reserved, 3), self.censored_private_floor_gib(spec)), source, mapped

    def typical_s(self, key_exact: str, key_family: str) -> float | None:
        """Median wall time of the last successful runs of this command, else of its family
        (3 or more); None without such history."""
        def walls(rows: list[dict[str, Any]]) -> tuple[float, ...]:
            return tuple(float(r["wall_s"]) for r in rows[-20:] if int(r["exit_code"]) == 0)

        return typical_wall_s(self._of_runs(False, key_exact, "walls", walls),
                              self._of_runs(True, key_family, "walls", walls))

    def _standard_rows(self, key_exact: str, key_family: str) -> list[dict[str, Any]]:
        """The last successful runs of this command, else of its family, when there are 3 or
        more of them; the runs its standards are measured on."""
        def ok(r: dict[str, Any]) -> bool:
            return int(r["exit_code"]) == 0

        rows = _last(self._by_exact.get(key_exact, []), ok, 20) or _last(self._by_family.get(key_family, []), ok, 20)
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

    def measured_cores(self, key_exact: str, key_family: str, declared_cores: float) -> float | None:
        """The cores a run of this command uses while it runs, at least 0.25: its CPU seconds over
        its wall seconds, summed over the last 20 runs, so that a build with nothing to do, over in
        a second, does not halve what the real ones use for minutes; else its family's (3 or more
        runs); None without them. A run on a contended machine or throttled by its own CPU limit
        (`cpu_contended`), or one of which that is not known, used what it was given: such runs only
        raise the figure. With no other ones it is at least one core (or the declared ones, if
        fewer): commands that were always starved would else count for ever less, and be starved by
        ever more of them."""
        def over_time(last: list[dict[str, Any]]) -> float:
            walls = [max(0.001, float(r["wall_s"])) for r in last]
            return sum(float(r["mean_cores"]) * w for r, w in zip(last, walls)) / sum(walls) if last else 0.0

        def derive(rows: list[dict[str, Any]]) -> tuple[int, float, int, float]:
            free = _last(rows, lambda r: float(r["mean_cores"]) > 0 and r.get("cpu_contended") == 0, 20)
            held = _last(rows, lambda r: float(r["mean_cores"]) > 0 and r.get("cpu_contended") != 0, 20)
            return len(free), over_time(free), len(held), over_time(held)

        n_free, free, n_held, held = self._of_runs(False, key_exact, "mean_cores", derive)
        if not n_free:
            f_free, family_free, f_held, family_held = self._of_runs(True, key_family, "mean_cores", derive)
            if not n_held:
                if f_free + f_held < 3:
                    return None
                held = family_held
            free = family_free if f_free >= 3 else min(1.0, float(declared_cores))
        return max(0.25, free, held)

    def mean_cores(self, key_exact: str, key_family: str, declared_cores: float) -> float:
        """`measured_cores`, else the declared cores."""
        cores = self.measured_cores(key_exact, key_family, declared_cores)
        return cores if cores is not None else max(0.25, float(declared_cores))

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
    """30-minute rolling window accounting for team -> class [6:3:1] -> member fair shares.

    `entries` holds one entry per team, class, submitter and `BUCKET_S` of clock: the sum of what the
    ticks in the bucket debited, `t` the bucket's start. The row is stored every tick, so its size is
    bounded by the time and the submitters, not by the ticks or the shards that run. An entry leaves
    when its bucket's start is out of the window: a debit counts for 1790 to 1800 s. Entries of one
    shard and tick each, as older dispatchers stored them, are read as they are."""

    WINDOW_S = 1800.0
    BUCKET_S = 10.0
    # The most entries stored, the newest: a guard on the size of the stored row. The window's 180
    # buckets reach it with 28 submitters (counted once per class) that run in every bucket.
    MAX_ENTRIES = 5000

    def __init__(self, entries: list[dict[str, Any]] | None = None, aged_dispatches: int = 0) -> None:
        self.entries: list[dict[str, Any]] = list(entries or [])
        self.aged_dispatches = int(aged_dispatches)
        # The entries by (t, team, class, submitter), those read from the store too: a debit adds to
        # its bucket's entry, whichever tick or dispatcher made it.
        self._by_key = {(e["t"], e["team"], e["prio"], e["who"]): e for e in self.entries}

    def prune(self, now: float) -> None:
        cutoff = now - self.WINDOW_S
        self.entries = [e for e in self.entries if float(e["t"]) >= cutoff]

    def debit(self, *, team: str, prio: str, who: str, shard_s: float, now: float) -> None:
        if shard_s <= 0:
            return
        start = now // self.BUCKET_S * self.BUCKET_S
        key = (start, team, prio, who.lower())
        entry = self._by_key.get(key)
        if entry is None:
            entry = self._by_key[key] = {"t": start, "team": team, "prio": prio, "who": who.lower(), "s": 0.0}
            self.entries.append(entry)
        entry["s"] += float(shard_s)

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
        return {"entries": self.entries[-self.MAX_ENTRIES:], "aged_dispatches": self.aged_dispatches}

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


def waiting_shards(jobs: list[dict[str, Any]],
                   started: set[tuple[str, str]] | frozenset[tuple[str, str]] = frozenset()) -> int:
    """The number of `ready` shards of queued or running jobs that have not started (matching the
    scope of the tick event's `waiting` count): excludes `pending` shards still waiting on
    `after`, shards in `started` (begun this tick), cancelled shards, and the shards of a job
    being cancelled."""
    count = 0
    for job in jobs:
        if job["state"] not in ("queued", "running") or job.get("cancel_requested"):
            continue
        cancel_shards = set(job.get("cancel_shards") or [])
        for sh in job["shards"]:
            sid = sh["shard_id"]
            if sh["state"] != "ready" or sid in cancel_shards or (job["id"], sid) in started:
                continue
            count += 1
    return count


def busy_limit_after(active: bool, value: float, busy_limit: float, room_limit: float) -> bool:
    """Whether a single admission-control limit is active after a tick that finds `value`, given
    whether it was (`active`): it becomes busy above `busy_limit` and has room again at or below
    `room_limit`, so that one crossing makes one transition. Never with `busy_limit` 0 (off)."""
    if busy_limit <= 0:
        return False
    return value > (room_limit if active else busy_limit)


def busy_after(
    active: bool,
    waiting_core_h: float,
    cfg: QueueConfig,
    waiting_shards_n: int | None = None,
) -> bool:
    """Whether the queue is busy after a tick that finds `waiting_core_h` of waiting work
    (and `waiting_shards_n` waiting shards, when given), given whether it was (`active`): it
    becomes busy above `busy_core_h` (or `busy_shards`) and has room again at or below
    `room_threshold_core_h()` (and `room_threshold_shards()`), so that one crossing makes one
    transition. Never for a limit set to 0 (off)."""
    core_h = busy_limit_after(active, waiting_core_h, cfg.busy_core_h, cfg.room_threshold_core_h())
    shards = waiting_shards_n is not None and busy_limit_after(
        active, waiting_shards_n, cfg.busy_shards, cfg.room_threshold_shards()
    )
    return core_h or shards


# ------------------------------------------------------------------
# DAG Advancement & Memory Containment Policy
# ------------------------------------------------------------------

# ------------------------------------------------------------------
# Job placement: one host per job
# ------------------------------------------------------------------

def instance_id(build: str, host: str) -> str:
    """The shard row that runs build `build` again on `host` (a worker's name) for a
    shard placed there: `B@H` (`@` is in no shard id and no worker name)."""
    return f"{build}@{host}"


def size_key(job_id: str, shard_id: str, spec: dict[str, Any]) -> tuple[str, str]:
    """What the size an attempt of a shard reached is kept under (`plan(reached=...)`): a build and
    its instances on other hosts are one command, an archive row (a pack, a fetch) is its own."""
    return job_id, shard_id if spec.get("archive") else str(spec.get("instance_of") or shard_id)


def instance_host(shard_id: str) -> str:
    """The host an instance row's id names."""
    return shard_id.rsplit("@", 1)[1]


# An instance row that packs build `B`'s outputs on host `H` as an archive: `B#pack@H` (`#` is in
# no shard id; `instance_host` reads it like any instance's).
PACK_MARK = "#pack@"


def pack_id(build: str, host: str) -> str:
    """The row that packs build `build`'s outputs on `host` (docs/scheduling.md, "Archive transfer")."""
    return f"{build}{PACK_MARK}{host}"


# An instance row that applies writer `W`'s result to the submitter's workspace, on the host of the
# machine that holds it: `W#apply@<host>` (docs/queue.md, "Writes and results back";
# `instance_host` reads it).
APPLY_MARK = "#apply@"
APPLY_KEY = "queue-apply"
# What an apply counts of its host's CPU budget while its row runs, whatever its runs measured: over
# 72 h (12-22 to 12-25) 55,664 applies used 3.5 CPU-hours in 77 hours between start and end, most of
# which is the handoff to the worker and back. It does not wait for the budget (`_over_cores`,
# `_fits_beside`) or for CPU throttling (`_backpressure_holds`): `APPLIES_PER_HOST` bounds how many
# run on a host at once (reason `applies`). A
# place is held through the handoff, so the limit is well above what the applies' work needs: in a
# replay of those 72 h they waited 3,054 h with a limit of 4 and 326 h with 16 (5,395 h logged).
APPLY_CORES = 0.05
APPLIES_PER_HOST = 16


def apply_id(shard: str, host: str) -> str:
    """The row that applies writer `shard`'s result to the submitter's workspace on `host`."""
    return f"{shard}{APPLY_MARK}{host}"


def is_apply_of(row_id: str | None, shard: str) -> bool:
    """Whether `row_id` names an apply row of writer `shard` (on any host)."""
    return str(row_id or "").startswith(f"{shard}{APPLY_MARK}")


def apply_spec(base: dict[str, Any], workspace: str, host: str) -> dict[str, Any]:
    """The spec of writer `base`'s apply row on `host`: one core, in the submitter's workspace
    (`tree` home there), the writer's writes as its writes (so it never runs beside a writer of
    the same paths there), its own command key."""
    return {**base, "id": apply_id(base["id"], host), "instance_of": base["id"], "kind": "task", "after": [],
            "apply": True, "cmd": ["dasteam-apply", base["id"]], "cwd": workspace, "cores": 1,
            "expected_s": 2.0, "timeout_s": None, "long": None, "requires": [], "pools": {}, "mem_gib": 0.25,
            "mem_cap_gib": None, "idempotent": True,
            "key_exact": APPLY_KEY, "key_family": APPLY_KEY, "profile": APPLY_KEY, "workload": None,
            "key_workload": None}


def result_writers(job: dict[str, Any]) -> dict[str, list[str]]:
    """The shards of a job with a commit whose declared writes come back as a result
    (`results`), each with those writes relative to the repository root: the tasks that declare
    writes (submit queues no other, `checks.submit_refusals`). Empty for a job without a commit."""
    manifest = job["manifest"]
    src = manifest.get("source")
    shards = manifest.get("shards") or []
    if not isinstance(src, dict) or not isinstance(src.get("writes"), dict):
        return {}
    return {s["id"]: list(src["writes"][s["id"]]) for s in shards
            if s.get("kind") != "build" and s.get("writes") and s["id"] in src["writes"]}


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


def fetch_source(via: str | None) -> str | None:
    """The host a `build_hosts` row's outputs are fetched from (`via` `fetch:<host>`), or None
    when they are built there."""
    return via[len("fetch:"):] if via and via.startswith("fetch:") else None


def job_roots(manifest: dict[str, Any]) -> dict[str, str]:
    """The trees a job's archives name their outputs by (`archive.rooted`): its own repository's
    (`self`: its commit's checkout root, else its workspace) and each second repository's
    (`repos/<name>`)."""
    src = manifest.get("source")
    src = src if isinstance(src, dict) else {}
    roots = {"self": str(src.get("root") or manifest.get("workspace") or "")}
    for name, r in sorted((src.get("repositories") or {}).items()):
        roots[f"repos/{name}"] = str(r.get("root"))
    return roots


def execution_writes(job: dict[str, Any], spec: dict[str, Any]) -> list[str]:
    """The declared outputs in the physical execution tree, named independently of its submitter.

    Build output defaults are normalized into an execution set at submit. Paths outside the job's
    repositories keep their ordinary normalized names."""
    manifest, declared = job["manifest"], tuple(spec.get("writes") or ())
    if not declared:
        return []

    def make() -> list[str]:
        roots = job_roots(manifest)
        return [rooted(w, roots) or os.path.normpath(w) for w in declared]

    return list(derive(manifest, ("execution_writes", declared), make))


def collided_paths(manifest: dict[str, Any], perm_denied: Any) -> list[str]:
    """The `.lake` directories, named as `execution_writes`, of the files in the job's checkouts that a
    failed attempt's `perm_denied` records name (`runner.record_perm_denied`)."""
    src = manifest.get("source")
    src = src if isinstance(src, dict) else {}
    labels = {str(src.get("project")): "self",
              **{str(r.get("project")): f"repos/{name}" for name, r in (src.get("repositories") or {}).items()}}
    got = set()
    for rec in perm_denied if isinstance(perm_denied, list) else []:
        parts = str(rec.get("path") or "").split("/") if isinstance(rec, dict) else []
        if ".checkouts" not in parts:
            continue
        project, _, *there = [*parts[parts.index(".checkouts") + 1:], "", ""]
        if project in labels and ".lake" in there:
            got.add("/".join([labels[project], *there[:there.index(".lake") + 1]]))
    return sorted(got)


def collided_writes(job: dict[str, Any], spec: dict[str, Any]) -> list[str]:
    """What the shard of `spec` writes beside its declared outputs, as a collision with another shard
    of its job showed (`Dispatcher._collided`), named as `execution_writes`."""
    noted = job.get("collided_writes")
    return noted.get(spec.get("instance_of") or spec["id"], []) if noted else []


def fetched_builds(job: dict[str, Any]) -> dict[str, frozenset[str]]:
    """By host, the job's builds whose outputs came there by fetch, not by a build there."""
    got: dict[str, set[str]] = {}
    for r in job.get("build_hosts") or []:
        if fetch_source(r.get("via")) is not None:
            got.setdefault(r["host"], set()).add(r["build_id"])
    return {host: frozenset(builds) for host, builds in got.items()}


def fetched_needed(job: dict[str, Any], spec: dict[str, Any],
                   fetched: dict[str, frozenset[str]] | None = None) -> dict[str, frozenset[str]]:
    """By host, the fetched builds there (`fetched`: `fetched_builds`) that the shard of `spec` comes
    after, directly or through other shards. None for an archive row, which runs no build command,
    and for an apply, which reads no build."""
    fetched = fetched_builds(job) if fetched is None else fetched
    if not fetched or spec.get("archive") or spec.get("apply"):
        return {}
    before = builds_upstream(job["manifest"]).get(spec.get("instance_of") or spec["id"], frozenset())
    return {host: need for host, builds in fetched.items() if (need := before & builds)}


def fetched_before(job: dict[str, Any], spec: dict[str, Any],
                   fetched: dict[str, frozenset[str]] | None = None) -> dict[str, list[str]]:
    """By host, the outputs of `fetched_needed` there, named as `execution_writes`. A build among those
    that need them may make them again (its build tool may not take fetched outputs as its own), so
    there they count as its writes, and as what every other shard reads."""
    manifest = job["manifest"]

    def outputs(builds: frozenset[str]) -> list[str]:
        return sorted({w for s in manifest["shards"] if s["id"] in builds for w in execution_writes(job, s)})

    return {host: derive(manifest, ("fetched_outputs", builds), functools.partial(outputs, builds))
            for host, builds in fetched_needed(job, spec, fetched).items()}


def upstream_outputs(
    job: dict[str, Any], spec: dict[str, Any],
    upstream_map: dict[str, frozenset[str]] | None = None,
) -> list[str]:
    """The outputs (named as `execution_writes`) of every build the shard of `spec` comes after,
    directly or through other shards. Empty for an archive row or an apply. Used to keep an archive
    fetch from rewriting outputs that a running shard reads even when the upstream build was built
    locally rather than fetched."""
    if spec.get("archive") or spec.get("apply"):
        return []
    manifest = job["manifest"]
    umap = builds_upstream(manifest) if upstream_map is None else upstream_map
    before = umap.get(spec.get("instance_of") or spec["id"], frozenset())
    if not before:
        return []

    def outputs(builds: frozenset[str]) -> list[str]:
        return sorted({w for s in manifest["shards"] if s["id"] in builds for w in execution_writes(job, s)})

    return derive(manifest, ("upstream_outputs", before), functools.partial(outputs, before))


def run_files(job: dict[str, Any], spec: dict[str, Any], host: str) -> dict[str, Any]:
    """What the run of `spec` on `host` writes and reads there, as the fields of its `RunningShardView`."""
    writes = [*execution_writes(job, spec), *collided_writes(job, spec)]
    there = fetched_before(job, spec).get(host, [])
    up = upstream_outputs(job, spec)
    is_fetch = spec.get("archive") == "fetch"
    if spec.get("kind") == "build":
        return {"writes": [*writes, *there], "reads": [], "is_build": True,
                "is_fetch": is_fetch, "upstream_reads": up}
    return {"writes": writes, "reads": there, "is_build": False,
            "is_fetch": is_fetch, "upstream_reads": up}


def output_checkouts(manifest: dict[str, Any], spec: dict[str, Any]) -> list[str]:
    """The checkouts a build's outputs lie in on a build server, by repository ("" the workspace's,
    else a second repository's name): those of the repositories its writes lie in (`job_roots`),
    the workspace's when none does. Its key is recorded on each of them, and a job that relies on
    its outputs there leases each of them by the key (`checkouts`)."""
    roots = job_roots(manifest)
    got = {"" if label == "self" else label.removeprefix("repos/") for label, root in roots.items()
           if any(rooted(w, {label: root}) is not None for w in spec.get("writes") or [])}
    return sorted(got) or [""]


def source_identity(manifest: dict[str, Any]) -> str | None:
    """The source identity of a job's checkouts (`gittree.joined_identity`): its commit's tree, then
    each second repository's; None for a job without a commit."""
    src = manifest.get("source")
    if not isinstance(src, dict) or not src.get("tree"):
        return None
    repos = src.get("repositories") or {}
    return joined_identity(str(src["tree"]), {str(n): r.get("tree") for n, r in repos.items()})


def checkout_key(job: dict[str, Any], builds: dict[str, str] | None = None) -> str:
    """The checkout job `job` runs in on a build server (docs/scheduling.md, "Build outputs per machine"):
    one of its source identity and build recipe (`build_recipe`, of its build keys `builds`), shared
    by every job of both there; of the identity alone for a job without builds. A job whose writers
    return results changes its tree: its checkout is its own (its id). A job that holds a checkout
    keeps it until it ends: its key is that checkout's, as the build servers publish it
    (`held_checkout`, `Dispatcher._note_held`), whatever rule it was leased by."""
    ident = source_identity(job["manifest"])
    if ident is None or result_writers(job):
        return str(job["id"])
    if job.get("held_checkout"):
        return f"tree:{job['held_checkout']}"
    recipe = build_recipe(job, build_keys(job) if builds is None else builds)
    return f"tree:{ident} recipe:{recipe}" if recipe else f"tree:{ident}"


def build_recipe(job: dict[str, Any], builds: dict[str, str]) -> str | None:
    """What the builds of job `job` (keys `builds`) leave in a checkout: a digest of the whole set
    of (output path, build key) over all of them; None without builds. Two jobs of one source
    identity and different recipes would replace each other's outputs, so they share no checkout.
    The whole set, not path by path: declared outputs nest (one job's `.` holds another's `a/b`),
    a job may write one path under several keys, and a build may write more than it declares."""
    specs = {s["id"]: s for s in job["manifest"].get("shards") or []}
    made = {(w, key) for b, key in builds.items() for w in execution_writes(job, specs[b]) or [""]}
    return hashlib.sha256(json.dumps(sorted(made)).encode()).hexdigest()[:16] if made else None


def shares_checkout(job: dict[str, Any]) -> bool:
    """Whether job `job` runs in a checkout it shares with the others of its key (`checkout_key`)."""
    return checkout_key(job) != str(job["id"])


@dataclass(frozen=True)
class RepositoryKeys:
    """What a job's second repositories are leased by where that is not the job's own checkout key
    (`repository_keys`): `leases`, by repository; `rooted`, the repository each of their builds is
    rooted in; `builds`, those builds' keys."""
    leases: dict[str, str]
    rooted: dict[str, str]
    builds: dict[str, str]


def repository_keys(job: dict[str, Any]) -> RepositoryKeys:
    """A second repository's checkout is of that repository alone: its tree and the recipe of the
    builds rooted in it, whatever commit the job's workspace is at and whether the job returns
    results (they go into the workspace only). A build is rooted in the repository that holds its
    working directory and all its declared writes, when its command names no other repository of
    the job; its key is of that repository's tree, and it runs without the variables that name
    another (`runner.run_gate`), so it cannot take from them what its key does not cover. A repository that anything else writes or works
    in is leased by the job's own key, as is one the job already holds by another name
    (`held_repositories`, as the build servers publish it), until the job ends."""
    manifest = job["manifest"]
    src = manifest.get("source")
    repos = (src.get("repositories") or {}) if isinstance(src, dict) and source_identity(manifest) else {}
    if not repos:
        return RepositoryKeys({}, {}, {})
    roots = job_roots(manifest)
    specs = {s["id"]: s for s in manifest.get("shards") or []}
    leases: dict[str, str] = {}
    rooted_in: dict[str, str] = {}
    keys: dict[str, str] = {}
    for name in sorted(repos):
        label = f"repos/{name}"
        here = {label: roots[label]}
        others = [r for other, r in roots.items() if other != label and r]
        mine: dict[str, str] = {}
        own = True
        ident = f"{name}:{repos[name].get('tree')}"
        for sid, sp in specs.items():
            writes = [str(w) for w in sp.get("writes") or []]
            inside = [rooted(w, here) is not None for w in writes]
            works = rooted(str(sp.get("cwd") or roots["self"]), here) is not None
            if not works and not any(inside):
                continue
            cmd = sp.get("cmd")
            text = " ".join(str(c) for c in cmd) if isinstance(cmd, list) else str(cmd)
            if not (sp.get("kind") == "build" and works and writes and all(inside)
                    and not any(names_tree(text, r) for r in others)):
                own = False
                break
            mine[sid] = archive_key(specs, sid, roots, ident)
        if not own:
            continue
        made = sorted((rooted(str(w), here), key) for sid, key in mine.items() for w in specs[sid]["writes"])
        lease = f"{ident} recipe:{hashlib.sha256(json.dumps(made).encode()).hexdigest()[:16]}" if made else ident
        if (job.get("held_repositories") or {}).get(name, lease) != lease:
            continue
        leases[name] = lease
        rooted_in.update({sid: name for sid in mine})
        keys.update(mine)
    return RepositoryKeys(leases, rooted_in, keys)


@dataclass(frozen=True)
class JobKeys:
    """A job's checkout (`checkout_key`), whether it shares it (`shares_checkout`), the keys of the
    builds whose outputs it shares (`build_keys`; of a job that does not share its checkout, those
    rooted in a second repository) and its second repositories' own leases (`repository_keys`):
    each walks its manifest, so a tick takes them once per job (`job_keys`)."""
    checkout: str
    shares: bool
    builds: dict[str, str]
    repositories: RepositoryKeys = field(default_factory=lambda: RepositoryKeys({}, {}, {}))

    @property
    def lease(self) -> str:
        """The checkout as the build servers record it on its lease (`CheckoutPool.prepare`, `tree`)."""
        return self.checkout.removeprefix("tree:")

    def lease_of(self, build: str) -> str:
        """The lease of the checkout that holds build `build`'s outputs."""
        name = self.repositories.rooted.get(build)
        return self.lease if name is None else self.repositories.leases[name]

    def scope(self, spec: dict[str, Any]) -> str:
        """The checkout shard `spec` (or the build it is an instance of) writes in: writes exclude
        each other, and builds of one key wait for each other, per scope and machine."""
        build = str(spec.get("instance_of") or spec.get("id"))
        return f"tree:{self.lease_of(build)}" if build in self.repositories.rooted else self.checkout


def job_keys(job: dict[str, Any]) -> JobKeys:
    """`JobKeys` of job `job`: they follow from its manifest and the leases it holds."""
    def make() -> JobKeys:
        repos = repository_keys(job)
        builds = build_keys(job, repos)
        ck = checkout_key(job, builds)
        shares = ck != str(job["id"])
        return JobKeys(ck, shares, builds if shares else repos.builds, repos)

    held = tuple(sorted((job.get("held_repositories") or {}).items()))
    return derive(job["manifest"], ("job_keys", job["id"], job.get("held_checkout"), held), make)


def build_keys(job: dict[str, Any], repos: RepositoryKeys | None = None) -> dict[str, str]:
    """The build key of each build of a job with a commit (`archive.build_key`, of its source
    identity, or of the one repository it is rooted in, `repository_keys`): a build runs once per
    key per checkout, across the jobs that share it."""
    ident = source_identity(job["manifest"])
    if ident is None:
        return {}
    specs = {s["id"]: s for s in job["manifest"].get("shards") or []}
    roots = job_roots(job["manifest"])
    own = (repository_keys(job) if repos is None else repos).builds
    return {b: own.get(b) or archive_key(specs, b, roots, ident) for b, sp in specs.items() if sp.get("kind") == "build"}


def outputs_travel(spec: dict[str, Any], roots: dict[str, str]) -> bool:
    """Whether a build's outputs may reach another machine as an archive (packed on the machine
    that holds them, fetched by another): not when they are bound to the path they were built at
    (`bound_outputs`), which differs between machines' checkouts, nor when the build declared none
    (`outputs_defaulted`; a manifest stored by older code has no such mark), nor when one is or holds
    the root of one of the job's repositories `roots` (`job_roots`): that is a checkout, not what
    the build produced (`archive.whole_root`). The one rule of it: such a build is never a fetch, so
    never packed, and its outputs reach a machine only by building there."""
    if spec.get("bound_outputs") or spec.get("outputs_defaulted"):
        return False
    return not any(whole_root(str(w), roots) for w in spec.get("writes") or [])


def archive_key(specs: dict[str, dict[str, Any]], build: str, roots: dict[str, str], source: str) -> str:
    """The archive key of build `build` made from sources of identity `source` (`archive.build_key`)."""
    sp = specs[build]
    return build_key(source, sp.get("cmd"), str(sp.get("cwd") or roots["self"]), sp.get("writes") or [],
                     {str(k): str(v) for k, v in (sp.get("env") or {}).items()}, roots,
                     bound=bool(sp.get("bound_outputs")))


def _archive_spec(base: dict[str, Any], sid: str, action: str, key: str, roots: dict[str, str],
                  **more: Any) -> dict[str, Any]:
    """The spec of a pack or fetch row of build `base` (`archive`): one core declared for
    admission before history is learned (exempt from `shard_cpu_cap_factor`, since
    `archive_parts.workers()` bounds its own pool), its own command key (its history is its own,
    not the build's), the build's outputs as its writes, each named by its repository
    (`archive.rooted`; an output in none keeps its path, and the pack refuses it)."""
    first_s = first_estimate_s(action, more.pop("out_bytes", None))
    cmd = ["dasteam-archive", action, "--key", key, *(a for label, t in roots.items() for a in ("--root", f"{label}={t}"))]
    if action == "pack":
        cmd += ["--built-from", str(more.pop("built_from")), "--",
                *sorted(rooted(w, roots) or os.path.normpath(w) for w in base.get("writes") or [])]
    return {**base, "id": sid, "instance_of": base["id"], "archive": action, "cmd": cmd, "cores": 1,
            "expected_s": first_s, "timeout_s": None, "long": None,
            "key_exact": f"queue-archive:{action}", "key_family": f"queue-archive:{action}",
            "profile": f"queue-archive/{action}", "workload": None, **more}


def archive_row_spec(specs: dict[str, dict[str, Any]], build: str, host: str, src_host: str, roots: dict[str, str],
                     source: str, out_bytes: int | None = None) -> dict[str, Any]:
    """The row that packs build `build`'s outputs made from sources of identity `source` on
    `src_host` (`host` is `src_host`: `B#pack@S`), or that fetches them from there to `host`
    (`B@H`, after that pack); `out_bytes`, the outputs' bytes there, gives its first estimate."""
    key = archive_key(specs, build, roots, source)
    if host == src_host:
        return _archive_spec(specs[build], pack_id(build, host), "pack", key, roots,
                             kind="task", after=[], built_from=source, out_bytes=out_bytes)
    return _archive_spec(specs[build], instance_id(build, host), "fetch", key, roots,
                         after=[pack_id(build, src_host)], archive_host=src_host, out_bytes=out_bytes)


# The least a shard waits for a build whose outputs are not on its host (`_Placement._ready_s`).
NOT_THERE_S = 1.0
# What a host is charged beside the finish of a shard there while a build the shard needs is still to be
# asked for there (`_Placement.run`): a second build is worth its time, but not for a passing dip.
JOIN_GAIN_S = 30.0
# The work placed on a host and not started, in seconds of the whole host, from which a shard that only
# that host may run joins its tail, and how many shards of a tail are simulated at a time (`_Placement`).
TAIL_S = 600.0
TAIL_STEP = 32
# What a plan places anew (docs/scheduling.md, "What a plan places anew"): the shards of a class it
# places whatever the room, the cap per core free (`QueueConfig.placement_touch_cap`), and the
# number of plans in a row of which one at least places a waiting shard anew.
PLACE_LEAST = 64
PLACE_PER_CORE = 4
PLACED_WITHIN = 20


def builds_without_outputs(job: dict[str, Any]) -> frozenset[str]:
    """The job's own builds that ended other than done. A shard after one runs all the same only by
    `always` (its own, or that of a shard between them), so whatever the build's outcome: it needs
    no outputs of it, and none are made for it by running the build again on another host."""
    kind = {s["id"]: s.get("kind") for s in job["manifest"]["shards"]}
    return frozenset(sh["shard_id"] for sh in job["shards"]
                     if not sh.get("instance_of") and kind.get(sh["shard_id"]) == "build"
                     and sh["state"] in TERMINAL_SHARD_STATES and sh["state"] != "done")


def builds_before(specs: dict[str, dict[str, Any]], sid: str) -> frozenset[str]:
    """The builds shard `sid` comes after, directly or through other shards of any kind (`specs`:
    `shard_specs`): the outputs it needs, but those of the `builds_without_outputs`."""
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


def builds_upstream(manifest: dict[str, Any]) -> dict[str, frozenset[str]]:
    """The builds each shard of the manifest comes after (`builds_before`), whatever became of them. It
    follows from the manifest alone, so it is made once per kept manifest (`derive`); equal sets are one."""
    def make() -> dict[str, frozenset[str]]:
        after = {s["id"]: s.get("after") or [] for s in manifest["shards"]}
        builds = {s["id"]: frozenset((s["id"],)) for s in manifest["shards"] if s.get("kind") == "build"}
        got: dict[str, frozenset[str]] = {}
        one: dict[frozenset[str], frozenset[str]] = {}
        for sid in after:
            todo = [sid]
            while todo:
                before = [d for d in after[todo[-1]] if d in after]
                if missing := [d for d in before if d not in got]:
                    todo += missing
                    continue
                acc = frozenset().union(*(got[d] | builds.get(d, frozenset()) for d in before))
                got[todo.pop()] = one.setdefault(acc, acc)
        return got

    return derive(manifest, "builds_upstream", make)


def builds_not_there(job: dict[str, Any], spec: dict[str, Any], host: str) -> dict[str, str | None]:
    """The builds the shard of `spec` needs (`builds_before`, but the `builds_without_outputs`) whose
    outputs are not on `host`, each with the state of its run there (None: none). Read from the
    job's `build_hosts` rows as they are now, which hold the build's own run, its instance and its
    fetch alike; no estimate enters. The dispatcher starts no shard that has any."""
    need = builds_before({**shard_specs(job), spec["id"]: spec}, spec["id"]) - builds_without_outputs(job)
    there = {r["build_id"]: str(r["state"]) for r in job.get("build_hosts") or [] if r["host"] == host}
    return {b: there.get(b) for b in sorted(need) if there.get(b) != "done"}


def shard_specs(job: dict[str, Any]) -> dict[str, dict[str, Any]]:
    """Each of the job's shards by id: the manifest's, and the spec of each instance row `B@H`
    (`instance_of` `B`): build `B`'s, run on host `H` after the same builds (`after`). An archive
    row's spec comes from its own records alone: a pack `B#pack@H`'s from its `archive_source` and
    `archive_bytes`, a fetch's from its host's `build_hosts` row (`via` `fetch:<S>`) and those; never
    from the source host's row, which goes when that host's outputs are lost (a pack running there
    then ends like any shard of a lost worker, and the fetch after it is built instead)."""
    specs = {s["id"]: s for s in job["manifest"]["shards"]}
    ws = str(job["manifest"].get("workspace") or "")
    rows = {(r["build_id"], r["host"]): r for r in job.get("build_hosts") or []}
    roots = job_roots(job["manifest"])
    for sh in job["shards"]:
        base = sh.get("instance_of")
        if base and base in specs and APPLY_MARK in sh["shard_id"]:
            specs[sh["shard_id"]] = apply_spec(specs[base], ws, instance_host(sh["shard_id"]))
            continue
        if not (base and base in specs and specs[base].get("kind") == "build"):
            continue
        sid, host = sh["shard_id"], instance_host(sh["shard_id"])
        src = sh.get("archive_source")
        if PACK_MARK in sid:  # it packs the outputs the build made on its host
            if src:
                specs[sid] = archive_row_spec(specs, base, host, host, roots, src, sh.get("archive_bytes"))
            continue
        src_host = fetch_source((rows.get((base, host)) or {}).get("via"))
        if src_host and src:  # it fetches them from the archive `src_host` packs
            specs[sid] = archive_row_spec(specs, base, host, src_host, roots, src, sh.get("archive_bytes"))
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
            # A build's row on another host is as old as the shard it is for (`Dispatcher._ask_builds`).
            ready_at = sh.get("ready_at") if sh.get("instance_of") else None
            sh["state"], sh["ready_at"] = "ready", now if ready_at is None else ready_at
            updates.append({"shard_id": sid, "state": "ready", "ready_at": sh["ready_at"]})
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
    return not ap or (ap.get("state") == "applying" and is_apply_of(ap.get("owner"), sh["shard_id"]))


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


def runs_again(spec: Mapping[str, Any]) -> bool:
    """Whether the queue may run shard `spec` a second time: a build, or a shard declared idempotent."""
    return is_build(spec) or bool(spec.get("idempotent"))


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
    families: Iterable[str | None] | None = None,
) -> tuple[float, float, float]:
    """Statistical uncommitted memory reservation for a set of shards `(mem_gib, typical_gib, bound_gib)`
    or `(mem_gib, typical_gib, bound_gib, mean_gib)`.

    What the shards are expected to hold together is the sum of what each holds on average over
    its run. With a measured `mean_gib` that is the level expected (growth `mean - mem` adds
    linearly) and the distance from it to the bound is tail. Without one the mean is estimated
    from the typical peak, as below.

    Uncommitted expected growth (`typical - mem`) adds linearly scaled by `pending_factor`
    (peak-to-mean concurrency duty cycle; `1.0` = simultaneous peaks, `< 1.0` under cgroups +
    graceful preemption); tail uncertainty (`bound - max(mem, typical)`) adds in quadrature across
    key families and linearly within one, never exceeding the deterministic linear sum so a single
    shard is never charged more than its own `bound_gib`. Each bound is its shard's peak at one
    quantile (`1 - mem_exceed_target`, `mem_spread.py`), so for independent shards the quadrature
    of the tails is the sum's tail at that quantile: the tails add with factor 1. Shards of one
    key family are not independent: they run the same command on the same fixtures, in the same
    phase, and peak together, so their tails add linearly (`families`: the key family of each
    item, None or empty for a shard that is its own family, whose tail is in the quadrature alone).

    Returns `(total_committed, typical_pending, tail_pending)`.
    """
    pf = max(0.0, pending_factor)
    linear = typ_sum = tail_sq = 0.0
    by_family: dict[str, float] = {}
    if families is None:
        families = [None] * len(items)
    for item, family in zip(items, families, strict=True):
        lin_i, typ_i, tail_i = _mem_terms(item, pf)
        linear += lin_i
        typ_sum += typ_i
        if family:
            by_family[family] = by_family.get(family, 0.0) + tail_i
        else:
            tail_sq += tail_i * tail_i
    tail_sq += sum(t * t for t in by_family.values())
    total = _mem_total(linear, typ_sum, tail_sq)
    return total, typ_sum, max(0.0, total - typ_sum)


def _mem_terms(item: tuple[float, ...], pf: float) -> tuple[float, float, float]:
    """One shard's terms of `committed_mem_gib` (its linear bound, its expected growth and its
    tail), which add over shards: the tail in quadrature across key families."""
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
    return max(0.0, eff_bound - mem), typ, tail


def _mem_total(linear: float, typ_sum: float, tail_sq: float) -> float:
    """`committed_mem_gib`'s total from the summed terms."""
    return min(linear, typ_sum + math.sqrt(max(0.0, tail_sq)))


LIVE_MEM_BOUND_MIN_S = 60.0
LIVE_MEM_BOUND_ELAPSED_SHARE = 0.5
LIVE_MEM_BOUND_FACTOR = 1.5


def live_bound_gib(r: "RunningShardView", now: float) -> float:
    """The live effective bound of a running shard (`live_mem_bound`).

    Keeps the start bound until the shard has run `max(60 s, 0.5 * expected_s)`.
    From then on, returns `min(bound_gib, max(eff_typical_gib, 1.5 * mem_gib))`,
    recomputed every tick so it rises again at once when the shard grows.
    """
    elapsed = max(0.0, now - r.started_at)
    if elapsed < max(LIVE_MEM_BOUND_MIN_S, LIVE_MEM_BOUND_ELAPSED_SHARE * r.expected_s):
        return r.bound_gib
    return min(r.bound_gib, max(r.eff_typical_gib, LIVE_MEM_BOUND_FACTOR * r.mem_gib))


def running_mem_item(r: "RunningShardView", now: float, cfg: QueueConfig) -> tuple[float, ...]:
    """`r.mem_item`, with `bound` lowered to `live_bound_gib(r, now)` when `cfg.live_mem_bound` is on."""
    if not cfg.live_mem_bound:
        return r.mem_item
    bound = live_bound_gib(r, now)
    if bound == r.bound_gib:
        return r.mem_item
    return _mem_commitment_item(
        r.mem_gib, r.eff_typical_gib, bound, r.mean_gib,
        r.combined_typical_gib, r.combined_bound_gib, r.combined_mean_gib,
    )


def mem_model_summary(
    running: list["RunningShardView"], cfg: QueueConfig, *, now: float | None = None,
) -> dict[str, Any]:
    """What admission assumed about `running` (one machine's shards), for the event log, to set
    against the memory actually in use: `used_gib` now, `peak_sum_gib` if all were at their
    typical peak at once, `mean_sum_gib` over the `mean_known` shards with a measured mean, and
    the reservation for growth (`committed_gib`). When `cfg.live_mem_bound` is on and `now` is
    given, also records `live_bound_sum_gib` and `live_bound_active`."""
    committed = _committed_with_charge(
        [running_mem_item(r, now, cfg) if now is not None else r.mem_item for r in running],
        ((r.checkout, r.mapped_gib, r.mapped_resident_gib) for r in running),
        cfg.mem_pending_factor,
        [r.key_family for r in running],
    )
    known = [r for r in running if r.mean_gib is not None]
    out: dict[str, Any] = {
        "shards": len(running),
        "used_gib": round(sum(r.mem_gib for r in running), 2),
        "peak_sum_gib": round(sum(r.eff_typical_gib for r in running), 2),
        "mean_sum_gib": round(sum(min(float(r.mean_gib), r.bound_gib) for r in known), 2),
        "mean_known": len(known),
        "committed_gib": round(committed, 2),
    }
    if cfg.live_mem_bound and now is not None:
        live_bounds = [live_bound_gib(r, now) for r in running]
        out["live_bound_sum_gib"] = round(sum(live_bounds), 2)
        out["live_bound_active"] = sum(1 for r, lb in zip(running, live_bounds, strict=True) if lb < r.bound_gib)
    return out


# How far the cores the running shards were admitted with may exceed the CPU budget. They may at
# all because shards wait for much of their time; the bound is what a shard gets at worst: weighted
# by its admitted cores, on a full machine it still gets two thirds of them.
ADMITTED_PER_BUDGET = 1.5
# A build's instance row starts where fewer cores are free than it is priced with, but at least
# `ROW_START_SHARE` of them, rounded up to whole cores (`_row_start_cores`); of the rows that started so at most `ROWS_OVER_CORES` run on one host at a time
# (`_check_admission`). Most such rows end within seconds, all the shards placed there
# wait for them, and which row is one of them is not known before it runs. It counts with all its
# cores once it runs, so nothing else is admitted for what it takes too much. Not on one free core:
# on 12-26, 14 such rows that did build ran 1,392 s longer than usual in all, for at most 495 s of
# wait saved; those with less than half their cores free made 986 s of it and saved 15 s by its lower bound.
ROW_START_SHARE = 0.5
ROWS_OVER_CORES = 2


def host_cpu_used(running: list[RunningShardView]) -> float:
    """The cores of a build server's CPU budget its running shards take: what they count for
    (`counted_cores`), and at least their admitted cores (or what they count for, if more) over
    `ADMITTED_PER_BUDGET`, so that shards idle now cannot be joined by more than the machine
    could serve once they are not."""
    counted = sum(r.counted_cores for r in running)
    admitted = sum(max(r.counted_cores, r.admitted_cores or 0.0) for r in running)
    return max(counted, admitted / ADMITTED_PER_BUDGET)


def host_capacity(cfg: QueueConfig, *, cores_effective: float, outside_busy_cores: float,
                  mem_headroom_gib: float, queue_mem_room_gib: float | None,
                  services_busy_cores: float = 0.0,
                  dynamic_outside_cores: float | None = None) -> tuple[float, float]:
    """A build server's CPU budget and the memory room of its shards (what its worker publishes,
    `cpu_budget` and `avail_room_gib`): `target_cpu` of its cores less what runs outside the queue,
    at most `cpu_limit_cores`, less what its managed services use (no shard is counted for it), and
    at least one core; its headroom less `mem_reserve_gib`, within
    the room under the queue's cgroup limit (`queue_mem_room_gib`) less `mem_cgroup_reserve_gib`.

    With `dynamic_outside_cores` (the smoothed load outside the queue of a worker with `dynamic_cores`),
    the CPU budget is the worker's core limit, the smaller of those two, less that load and the
    services', at least `dynamic_cores_floor` and at most the limit. It bounds only what is admitted:
    no running shard is ended when it falls."""
    limit = math.inf
    if cfg.cpu_limit_cores is not None and cfg.cpu_limit_cores > 0:
        limit = float(cfg.cpu_limit_cores)
    if dynamic_outside_cores is not None:
        limit = max(1.0, min(limit, cfg.target_cpu * cores_effective))
        cpu_budget = min(limit, max(cfg.worker.dynamic_cores_floor,
                                    limit - dynamic_outside_cores - services_busy_cores))
    else:
        cpu_budget = min(limit, cfg.target_cpu * cores_effective - outside_busy_cores)
        cpu_budget = max(1.0, cpu_budget - services_busy_cores)
    room = mem_headroom_gib - cfg.mem_reserve_gib
    if queue_mem_room_gib is not None:
        room = min(room, queue_mem_room_gib - cfg.mem_cgroup_reserve_gib)
    return cpu_budget, room


def memory_short(headroom_gib: float, queue_mem_room_gib: float | None, cfg: QueueConfig) -> bool:
    """Whether the host or the queue's cgroup is close enough to its limit that evicting a shard
    relieves it."""
    return headroom_gib < cfg.mem_reserve_gib or (
        queue_mem_room_gib is not None and queue_mem_room_gib < cfg.mem_cgroup_reserve_gib + 2.0
    )


@dataclass
class ThrottleSignal:
    """The CPU-throttle backpressure of one worker: an exponential average of the throttled cores
    per tick (it starts at 0, as after a restart), entered at THROTTLE_ENTER_CORES and left below
    THROTTLE_LEAVE_CORES."""

    avg: float = 0.0
    entered: bool = False

    def update(self, throttled_cores: float) -> bool:
        """Takes one tick's throttled cores; returns whether the signal is entered."""
        self.avg = (1.0 - THROTTLE_EMA_WEIGHT) * self.avg + THROTTLE_EMA_WEIGHT * throttled_cores
        if self.entered:
            self.entered = self.avg >= THROTTLE_LEAVE_CORES
        else:
            self.entered = self.avg >= THROTTLE_ENTER_CORES
        return self.entered


@dataclass
class ReclaimStreak:
    """The successive samples of cgroup reclaim activity that gate reclaim backpressure. It enters
    after two active samples (`reclaim_admission_backpressure`) and, symmetrically, leaves after two
    quiet ones: the first quiet sample after an entry keeps the streak."""

    active: int = 0
    quiet: int = 0

    def update(self, active: bool) -> int:
        """Takes one sample; returns the streak to give `reclaim_admission_backpressure`."""
        if active:
            self.active += 1
            self.quiet = 0
        else:
            self.quiet += 1
            if self.active < 2 or self.quiet >= 2:
                self.active = 0
        return self.active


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

# Placement takes no running shard to end sooner than this (`expected_remaining_s`).
LEAST_REMAINING_S = 5.0


def expected_remaining_s(elapsed_s: float, expected_s: float, timeout_s: float | None,
                         least_s: float = LEAST_REMAINING_S) -> float:
    """The time a run `elapsed_s` into its expected `expected_s` is expected to run still. One
    already past its expected time is taken to run as long again as it has so far (a shard that
    overran its history says little about when it ends), and never past its timeout; but at least
    `least_s`."""
    total = expected_s if elapsed_s < expected_s else 2.0 * elapsed_s
    if timeout_s:
        total = min(total, float(timeout_s))
    return max(least_s, total - elapsed_s)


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
    # How many times longer it runs than without the CPU limit its machine sets it (`cpu_capped`):
    # `cores` and `expected_s` are those under the limit. 1: no limit binds.
    cpu_stretch: float = 1.0
    # It started where fewer than `cores` were free (`ROW_START_SHARE`).
    over_cores: bool = False
    # Of a build (`of_build`): whether its machine has built the same inputs before, and the kind of
    # runs its seconds and cores are of (`Figures.runs`). None: not a build; too few runs of that kind,
    # and the seconds and cores are the predictor's.
    outputs_there: bool | None = None
    build_runs: str | None = None
    # The profile level that produced a private admission reservation (`exact(n)`, `workload(n)`,
    # `family(n)`, or `global(n)`); None when combined admission stands.
    level: str | None = None
    # Of a doubt run (`doubted`, `src` `doubt`): the memory cap of this attempt, and the combined
    # reservation it would have had, which it runs again at when killed there. None: not one.
    doubt_cap_gib: float | None = None
    cautious_gib: float | None = None

    @property
    def reserved_gib(self) -> float:
        """The combined reservation: what a run's whole size is compared with."""
        return self.bound_gib if self.combined_bound_gib is None else self.combined_bound_gib

    def doubted(self, size_gib: float, cap_gib: float) -> PlanEstimate:
        """This estimate as a doubt run, where the worker caps each shard's memory: it reserves
        `size_gib` (`History.doubt_size_gib`), at least its typical peak, and may grow to a cap above
        that, at most `cap_gib`, the shard's own. Itself when that reserves no less."""
        typical = self.typical_gib if self.combined_typical_gib is None else self.combined_typical_gib
        reserve = round(max(typical, size_gib), 3)
        if reserve >= self.reserved_gib:
            return self
        return replace(self, src="doubt", bound_gib=min(self.bound_gib, max(self.typical_gib, reserve)),
                       combined_bound_gib=None if self.combined_bound_gib is None else reserve,
                       doubt_cap_gib=min(cap_gib, max(DOUBT_CAP_FACTOR * reserve, reserve + DOUBT_CAP_ROOM_GIB)),
                       cautious_gib=self.reserved_gib)

    def outgrew_doubt(self, gib: float) -> bool:
        """Whether it is a doubt run and `gib` is more than it reserved."""
        return self.doubt_cap_gib is not None and gib > self.reserved_gib

    def of_build(self, history: History, spec: Mapping[str, Any], worker: str | None) -> PlanEstimate:
        """This estimate of build `spec` on `worker`, its seconds and cores those of the runs that found
        its outputs there or of those that had to build (`build_estimates`); its memory as it is."""
        there = history.built_on(worker, inputs_of(spec))
        got = history.build_figures(spec, there)
        if got is None:
            return replace(self, outputs_there=there)
        return replace(self, expected_s=got.expected_s, cores=got.cores, outputs_there=there, build_runs=got.runs)

    def cpu_capped(self, cap: float | None) -> PlanEstimate:
        """This estimate where the shard may use at most `cap` cores (`shard_cpu_cap`; None: no
        limit). One that would use more uses `cap`, and takes as much longer: its CPU work,
        cores x seconds, stays the same."""
        if cap is None or self.cores <= cap:
            return self
        stretch = self.cores / cap
        return replace(self, cores=cap, expected_s=self.expected_s * stretch, cpu_stretch=self.cpu_stretch * stretch)

    def at_least(self, gib: float) -> PlanEstimate:
        """This estimate, reserving `gib` or more."""
        if self.bound_gib >= gib and (self.combined_bound_gib is None or self.combined_bound_gib >= gib):
            return self
        return replace(self, bound_gib=max(self.bound_gib, gib),
                       combined_bound_gib=None if self.combined_bound_gib is None else max(self.combined_bound_gib, gib))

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
        if self.cpu_stretch != 1.0:
            ev["cpu_stretch"] = self.cpu_stretch
        if self.over_cores:
            ev["over_cores"] = True
        if self.outputs_there is not None:
            ev["outputs_there"] = self.outputs_there
        if self.build_runs is not None:
            ev["build_runs"] = self.build_runs
        if self.level is not None:
            ev["level"] = self.level
        if self.doubt_cap_gib is not None:
            ev["doubt_cap"] = self.doubt_cap_gib
            ev["cautious"] = self.cautious_gib
        return ev

    @classmethod
    def from_event(cls, est: Any) -> PlanEstimate | None:
        """The estimate a `start` event's `est` recorded, None for one that does not parse."""
        try:
            mean, raw, mapped = est.get("mean"), est.get("raw"), est.get("mapped")
            combined_bound, combined_mean = est.get("combined_bound"), est.get("combined_mean")
            combined_typical = est.get("combined_typical")
            doubt_cap, cautious = est.get("doubt_cap"), est.get("cautious")
            return cls(typical_gib=float(est["typical"]), bound_gib=float(est["bound"]),
                       mean_gib=None if mean is None else float(mean), cores=float(est["cores"]),
                       expected_s=float(est["expected_s"]), src=str(est.get("src") or "default"),
                       raw=None if raw is None else tuple(float(v) for v in raw),
                       mapped_gib=None if mapped is None else float(mapped),
                       checkout=None if est.get("checkout") is None else str(est.get("checkout")),
                       combined_typical_gib=None if combined_typical is None else float(combined_typical),
                       combined_bound_gib=None if combined_bound is None else float(combined_bound),
                       combined_mean_gib=None if combined_mean is None else float(combined_mean),
                       cpu_stretch=float(est.get("cpu_stretch") or 1.0),
                       over_cores=bool(est.get("over_cores")),
                       outputs_there=None if est.get("outputs_there") is None else bool(est["outputs_there"]),
                       build_runs=None if est.get("build_runs") is None else str(est["build_runs"]),
                       level=None if est.get("level") is None else str(est["level"]),
                       doubt_cap_gib=None if doubt_cap is None else float(doubt_cap),
                       cautious_gib=None if cautious is None else float(cautious))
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


def _memory_fields(
    history: History, spec: dict[str, Any], typical: float, bound: float, mean: float | None, src: str,
) -> dict[str, Any]:
    """The memory fields and the `src` of a `PlanEstimate` with this combined reservation, after
    private admission (`_private_plan_memory_with_level`), beside which the combined one is kept."""
    private = _private_plan_memory_with_level(history, spec, bound)
    if private is None:
        return {"typical_gib": typical, "bound_gib": bound, "mean_gib": mean, "src": src,
                "mapped_gib": None, "checkout": None, "combined_typical_gib": None,
                "combined_bound_gib": None, "combined_mean_gib": None, "level": None}
    p_typical, p_bound, p_mean, mapped, charge, level = private
    return {"typical_gib": p_typical, "bound_gib": p_bound, "mean_gib": p_mean, "src": "private",
            "mapped_gib": mapped, "checkout": charge, "combined_typical_gib": typical,
            "combined_bound_gib": max(bound, p_bound), "combined_mean_gib": mean, "level": level}


def _history_memory(history: History, spec: dict[str, Any], src: str) -> dict[str, Any]:
    """`_memory_fields` of the reservation the history gives the shard."""
    typical, bound, _ = history.shard_mem_profile_gib(spec)
    return _memory_fields(history, spec, typical, bound,
                          history.mem_mean_gib(history.memory_key(spec), spec["key_family"]), src)


@dataclass(frozen=True)
class HistoryPart:
    """What a model estimate of a shard takes from the history whatever the model rolls
    (`model_plan_estimate`), so the same on every machine. `memory`: the memory fields when the
    history alone decides memory (`memory_predictor = "history"`), None when they depend on the roll."""

    measured_cores: float
    memory: Mapping[str, Any] | None

    @classmethod
    def of(cls, history: History, spec: dict[str, Any]) -> HistoryPart:
        return cls(history.measured_cores(spec["key_exact"], spec["key_family"], spec["cores"]) or 0.0,
                   _history_memory(history, spec, "model (history memory)")
                   if history.cfg.memory_predictor == "history" else None)


def model_plan_estimate(pred: Any, raw: Any, spec: dict[str, Any], history: History,
                        part: HistoryPart | None = None, answered: Sequence[bool] | None = None) -> PlanEstimate:
    """The plan estimate from the model's calibrated roll `pred` (a P: memory, memory high, CPU, CPU
    high, remaining s, remaining high s, peak, peak high) made of its raw roll `raw`: the typical
    peak P[6] and as the reservation the command's spread on it (`History.shard_reservation_gib`;
    the calibrated high peak P[7] while `history` has no spread), floored as History floors them
    (typical >= 0.25, reservation >= max(0.5, typical)), then the declaration (`declared_mem_gib`,
    a measured estimate); the mean memory P[0], the cores P[2], at least what the command's runs
    measured (`History.measured_cores`: P[2] is a median, which a command with many no-op runs
    pulls far below its real ones), and the expected seconds P[4].
    Private admission, when the level qualifies and there is a charge key, replaces those
    memory numbers and caps that reservation by this combined bound: the model was fitted
    to combined peaks, and a private peak cannot exceed the overall peak. The charge key is
    the git checkout, or the job workspace when `cwd` is outside one.
    `part`: what it takes from `history` alone, when the caller has read it already.
    `answered`: whether each of the model's 8 outputs is an answer (`ModelWeights.answered`: a quantity's
    two outputs, both within the range it was fitted to; None: all are). A figure made of one that is not is the history's, as
    where there is no model: the expected seconds (P[4]) and the cores (P[2]) those of `History.shard_estimate`,
    the mean memory (P[0]) the history's mean, and the peaks (P[6], P[7]) the history's memory as for
    `memory_predictor = "history"`."""
    if part is None:
        part = HistoryPart.of(history, spec)
    ok = (True,) * len(pred) if answered is None else tuple(answered)
    memory = part.memory
    if memory is None and not (ok[6] and ok[7]):
        memory = _history_memory(history, spec, "model (history memory)")
    if memory is None:
        typical = max(0.25, float(pred[6]))
        reserved = history.shard_reservation_gib(spec, typical)
        bound = max(0.5, typical, float(pred[7]) if reserved is None else reserved)
        typical, bound, _ = declared_mem_gib(typical, bound, "model", spec.get("mem_gib"))
        bound = max(bound, history.censored_floor_gib(spec))
        mean = float(pred[0]) if ok[0] else history.mem_mean_gib(history.memory_key(spec), spec["key_family"])
        memory = _memory_fields(history, spec, typical, bound, mean, "model")
    default_s, default_cores = history.shard_estimate(spec) if not (ok[2] and ok[4]) else (0.0, 0.0)
    return PlanEstimate(cores=max(float(pred[2]), part.measured_cores) if ok[2] else default_cores,
                        expected_s=float(pred[4]) if ok[4] else default_s,
                        raw=tuple(float(v) for v in raw), **memory)


def _private_plan_memory_with_level(
    history: History, spec: dict[str, Any], combined_bound_gib: float,
) -> tuple[float, float, float | None, float, str, str] | None:
    """`private_plan_memory`, plus the `private_admission_profile` level label (`source`)."""
    profile = history.shard_private_profile(spec)
    if profile is None:
        return None
    typical, upper, source, mapped = profile
    _git, charge = charge_key(spec.get("cwd"), spec.get("workspace"), history._checkout_cache)
    if charge is None:
        return None
    typical, bound, _ = declared_mem_gib(typical, upper, source, spec.get("mem_gib"))
    censored_floor = history.censored_private_floor_gib(spec)
    bound = max(bound, censored_floor)
    own = source.startswith(WORKLOAD_LEVEL)
    if not (own or source.startswith("global(")):
        bound = min(bound, float(combined_bound_gib))
        if source.startswith("family("):
            family_p99 = history.family_private_p99_gib(spec)
            if family_p99 is not None:
                cap = history.mem_cap_gib(spec["key_exact"], spec["key_family"], spec.get("mem_cap_gib"))
                floor = min(family_p99, cap)
                if spec.get("mem_gib") is not None:
                    floor = min(floor, float(spec["mem_gib"]))
                bound = max(bound, floor, censored_floor)
    mean = history.mem_mean_gib(spec["key_workload"] if own else history.memory_key(spec), spec["key_family"])
    return typical, bound, mean, mapped, charge, source


def private_plan_memory(
    history: History, spec: dict[str, Any], combined_bound_gib: float,
) -> tuple[float, float, float | None, float, str] | None:
    """Private admission for one start, or None when it does not apply.

    Returns `(typical, bound, mean, mapped, charge_key)` when the flag is on, the
    level qualifies, and there is a charge key. The key is the git checkout of `cwd`,
    or the job workspace when `cwd` is outside one (`checkout.charge_key`). `bound` is
    the private spread after the shard's declaration, then the minimum of that and
    `combined_bound_gib` (the combined reservation of this same start), which does not
    cut a workload's own runs or the global level (`global(n)`): it comes from the
    command's family then. For family-only admission (`family(n)`), the `W_FAM` p99 floor
    (bounded by shard cap and declaration, with censored floors preserved) also survives
    a smaller `combined_bound_gib`. The caller reserves that bound and charges `mapped`
    once on `charge_key`. None keeps the combined reservation and adds no tree charge:
    the flag is off, the level does not qualify, or there is neither a checkout nor a
    workspace."""
    got = _private_plan_memory_with_level(history, spec, combined_bound_gib)
    return None if got is None else got[:5]


def default_plan_estimate(history: History, spec: dict[str, Any]) -> PlanEstimate:
    """The default predictor's plan estimate: the History lookups the scheduler has always planned
    with (`shard_mem_profile_gib`, `mem_mean_gib`, `shard_estimate`). With private admission on
    and a charge key, the memory fields are that level's private reservation capped by this
    combined bound, and the mapped files are charged once on the key."""
    exp_s, cores = history.shard_estimate(spec)
    return PlanEstimate(cores=cores, expected_s=exp_s, **_history_memory(history, spec, "default"))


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
    worker: str  # the worker it runs on
    timeout_s: float | None = None
    typical_gib: float | None = None
    idempotent: bool = False
    mean_gib: float | None = None  # measured time-averaged memory of this command, if known
    # Private admission: the charge key (git checkout, or the job workspace when cwd is
    # outside one; already prefixed by the job for a checkout on a worker), the expected mapped size frozen
    # at start, and the largest mapped size resident now. `mapped_gib` None: no tree charge.
    checkout: str | None = None
    mapped_gib: float | None = None
    mapped_resident_gib: float = 0.0
    # The combined reservation, when `bound_gib` is the private one. None: `bound_gib`
    # is the combined reservation.
    combined_typical_gib: float | None = None
    combined_bound_gib: float | None = None
    combined_mean_gib: float | None = None
    # The checkout its job runs in on its worker (`checkout_key`), None: its job's own.
    checkout_key: str | None = None
    # The cores of the estimate it started with, None: those it counts for.
    admitted_cores: float | None = None
    over_cores: bool = False  # `PlanEstimate.over_cores` of that estimate
    # Its key family: with the others of it on the host, its tail adds linearly (`committed_mem_gib`).
    # None: its own family.
    key_family: str | None = None
    # What it reads in that checkout of outputs fetched there (`run_files`; a build's are among its
    # `writes`), and whether it is a build: only a build waits for the readers of what it writes.
    reads: list[str] = field(default_factory=list)
    is_build: bool = False
    # Whether it is an archive fetch (`archive == "fetch"`), which replaces its writes unconditionally.
    is_fetch: bool = False
    # Outputs of all builds it comes after (local or fetched), which a fetch must not overwrite under it.
    upstream_reads: list[str] = field(default_factory=list)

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

    @property
    def mapped_part(self) -> MappedPart:
        """This shard's part of `mapped_tree_charge`."""
        return (self.checkout, self.mapped_gib, self.mapped_resident_gib)

    def remaining_s(self, now: float, least_s: float = LEAST_REMAINING_S) -> float:
        """The time it is expected to run still (`expected_remaining_s`)."""
        return expected_remaining_s(max(0.0, now - self.started_at), self.expected_s, self.timeout_s, least_s)

    def write_scope(self) -> WriteScope:
        """The tree this running shard writes: its job's checkout on its worker (`checkout_key`)."""
        return (self.checkout_key or self.job_id, self.worker)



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
    # The worker it may start on: an instance row's own, else None until the plan's placement pass
    # sets the one it chose this tick.
    target: str | None = None
    # Its job names a commit (`manifest["source"]`): on a worker it runs in a checkout of it.
    # Submit queues no job without one; a worker takes none (`no-commit`).
    has_commit: bool = False
    # The capabilities it requires (its `requires`): it runs only on a host that has every one.
    requires: frozenset[str] = frozenset()
    # The worker its job is pinned to (`manifest["pin"]`), or None: it is placed only there.
    pin: str | None = None
    # The workers whose checkout of its job's commit could not be had (`jobs.tree_unusable`).
    tree_unusable: frozenset[str] = frozenset()
    # The checkout its job runs in on a host (`checkout_key`), None: its job's own.
    checkout_key: str | None = None
    # The execution-write paths in that checkout (`execution_writes`), the only form the exclusion sees.
    writes: list[str] = field(default_factory=list)
    # By host, the outputs fetched there of the builds it comes after (`fetched_before`); None: none.
    fetched: dict[str, list[str]] | None = None
    # Its build key, when it is a build of a job that shares its checkout (`build_keys`): of the
    # ready builds of one key in one checkout the plan starts one per tick, in its own order.
    build_key: str | None = None
    # The placement pass's choice for it, for the start event: host, predicted start, run and
    # finish there, and each eligible host's predicted finish.
    placed: dict[str, Any] | None = field(default=None, repr=False, compare=False)
    # Placed where build outputs it needs are not: the time until they are there. It starts nowhere
    # this tick (`host-build`), but ages and may hold room (`_aged_hold`). 0: they are there.
    builds_in_s: float = field(default=0.0, repr=False, compare=False)
    est: PlanEstimate | None = None  # the estimate its fields hold, which its start records
    # The estimate on each worker (by name), asked lazily at its first use and kept for the plan:
    # None, the one `est` for every worker.
    estimator: Callable[[str | None], PlanEstimate] | None = field(default=None, repr=False, compare=False)
    _on: dict[str | None, PlanEstimate] = field(default_factory=dict, repr=False, compare=False)
    _loads: dict[str | None, _MemLoad] = field(default_factory=dict, repr=False, compare=False)  # `load_on`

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

    @property
    def key_family(self) -> str | None:
        """Its key family (`RunningShardView.key_family`), None when its spec has none."""
        return self.spec.get("key_family") or None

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
        """Where this candidate writes on `host` (its placement when omitted; None before it): its
        job's checkout there (`checkout_key`)."""
        landing = self.target if host is None else host
        return None if landing is None else (self.checkout_key or self.job_id, landing)

    @property
    def tree(self) -> str:
        """Where it runs once placed: `host`, its job's checkout on the worker; for an apply row
        (`apply_spec`), `home`: the submitter's workspace, on the worker of its machine."""
        return "home" if self.spec.get("apply") else "host"

    @property
    def is_build(self) -> bool:
        """Whether it is a build: a job's own, an instance row, or a fetch of its outputs."""
        return self.spec.get("kind") == "build"

    @property
    def is_fetch(self) -> bool:
        """Whether it is an archive fetch (`archive == "fetch"`)."""
        return self.spec.get("archive") == "fetch"

    def writes_on(self, host: str | None) -> list[str]:
        """What it writes in its checkout on `host`: of a build, also the outputs fetched there that it
        may make again (`fetched_before`)."""
        there = self.fetched.get(host) if self.fetched and host is not None and self.is_build else None
        return [*self.writes, *there] if there else self.writes

    def reads_on(self, host: str | None) -> list[str]:
        """The outputs fetched to `host` that it reads there; of a build they are its writes."""
        return self.fetched.get(host, []) if self.fetched and host is not None and not self.is_build else []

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
                            combined_mean_gib=None if est is None else est.combined_mean_gib,
                            cpu_stretch=1.0 if est is None else est.cpu_stretch,
                            over_cores=est is not None and est.over_cores,
                            outputs_there=None if est is None else est.outputs_there,
                            build_runs=None if est is None else est.build_runs,
                            level=None if est is None else est.level,
                            doubt_cap_gib=None if est is None else est.doubt_cap_gib,
                            cautious_gib=None if est is None else est.cautious_gib)


@dataclass
class WorkerView:
    """Capacity snapshot of one build server (a `queue worker`, the coordinator's included)."""

    name: str
    allow_exclusive: bool = False
    checkouts: bool = False  # it runs a job's shards in checkouts of its commit (`checkouts`)
    cpu_budget: float = 1.0
    cpu_used: float = 0.0
    avail_room_gib: float = 0.0
    running: list[RunningShardView] = field(default_factory=list)
    backpressure: str | None = None
    max_starts: int | None = None  # None => inherit cfg.max_starts_per_tick; 0 => unlimited
    # The capabilities its probes found (`capabilities.host_set`); empty until they have run.
    capabilities: frozenset[str] = frozenset()
    # `[machine] only`: it takes only shards that require one of these; empty: any.
    only: frozenset[str] = frozenset()
    # The most room it has had lately with nothing of the queue running (`Dispatcher._most_room`);
    # None: only what it has now is known.
    max_room_gib: float | None = None
    # The factor of the CPU limit it sets each shard (`config.shard_cpu_cap`); 0: it sets none, or
    # publishes none.
    shard_cpu_cap_factor: float = 0.0
    pressure_reserve_gib: float = 0.0  # subtracted from avail_room_gib only for admission
    mem_capped: bool = False  # the kernel holds each of its shards to a memory cap of its own (cgroup v2)


@dataclass(frozen=True)
class AgedHold:
    """The shard one plan holds room for, as the next plan takes it on (`plan(last_hold=...)`)."""

    job_id: str
    shard_id: str
    host: str  # where its room is held
    # When it was expected to start, as predicted when it became the holder. For the log only.
    promised_at: float
    since: float  # when it became the holder there


class _KeptEstimates(dict[str | None, PlanEstimate]):
    """The estimates by worker (`CandidateShard._on`) an earlier plan placed a shard with. Picking
    refuses the shard by them, and reads them anew before it starts it (`_Plan._pick_worker`)."""


@dataclass(frozen=True)
class LastPlacement:
    """Where a plan has a shard wait, as the next plan takes it on (`plan(last_placed=...)`)."""

    host: str
    ready_at: float  # the shard's: another one is another wait (a new attempt), which is placed anew
    builds_at: float | None  # when the builds it needs are to be on `host`; None: they were there
    why: str | None  # what it waited for
    ests: _KeptEstimates  # its estimates, as it was placed
    placed: dict[str, Any]  # `CandidateShard.placed`, as it was placed
    plans: int  # how many plans have left it there since


@dataclass
class PlanResult:
    starts: list[CandidateShard] = field(default_factory=list)
    blocked_reasons: dict[tuple[str, str], str] = field(default_factory=dict)
    aged_hold_for: tuple[str, str] | None = None
    shadow_s: float | None = None  # under an aged hold: when the held shard is expected to fit
    # The hold of `aged_hold_for`, for the next plan (`plan(last_hold=...)`).
    aged_hold: AgedHold | None = None
    # For the log only: why the last plan's hold ended in this one (`_Plan._go_on_holding`).
    aged_hold_end: str | None = None
    # For the log only: the holder left its host in this plan: `from`, `to` and `why`, which is why it
    # lost that host (`_Placement._hold_lost_why`), `waited` (`_Plan._start_elsewhere`), or `unplaced`:
    # it is on another host although placement did not say that it lost this one.
    aged_hold_moved: dict[str, str | None] | None = None
    # The hosts (worker names) draining for a waiting exclusive shard this tick.
    draining: list[str | None] = field(default_factory=list)
    # For the log only (no decision reads it): per host, the ready shards it could take, and why
    # each of the others did not start there (`_host_waits_summary`).
    host_waits: dict[str, Any] = field(default_factory=dict)
    # Per pinned job with shards that wait for cores or memory on its host (`PIN_WAITS`): those
    # shards, and the other hosts that could run them but for the pin and have room, after this
    # plan's starts, for the one ready longest.
    pin_waits: dict[str, tuple[list[str], list[str]]] = field(default_factory=dict)
    # For the log only: per shard whose reason is `only:<host>:<names>`, why each host may not run it
    # whatever the load (`_WorkerState.ineligible_reason`): that reason names one of them.
    only_hosts: dict[tuple[str, str], dict[str, str]] = field(default_factory=dict)
    # For the log only: of the shards whose reason is `mem`, the first `MEM_WAITS_MAX` in the order
    # the plan last checked them, each `[job id, shard id, key family, GiB, host]`: the memory it
    # would commit alone on the host it may start on, whose room is short.
    mem_waits: list[list[Any]] = field(default_factory=list)
    # The builds this tick's placements need on a host that has not got their outputs and is not
    # building them: each `(job id, build shard id, host)` once.
    host_builds: list[tuple[str, str, str]] = field(default_factory=list)
    # For the log only: of each of `host_builds`, the shard that asked for it, how long that one has
    # been ready, and what its start there waits for (`_Placement._note_wait`); and of the build's own
    # row what it needs there and why that host does not take it now (`_Placement.note_asks`).
    asked_by: dict[tuple[str, str, str], dict[str, Any]] = field(default_factory=dict)
    # The ready shards that can never start: a build they need failed on every host that may run
    # them (`host_builds` "failed"); each `(job id, shard id)`, its reason `host-build-failed`.
    build_failed: list[tuple[str, str]] = field(default_factory=list)
    # The ready shards no host that may run them can hold: each `(job id, shard id, the size an
    # attempt had reached when its memory ended it, the most room any of those hosts has had
    # lately)`, its reason `too-large`.
    too_large: list[tuple[str, str, float, float]] = field(default_factory=list)
    # Those of `too_large` that no attempt of theirs says it of, but the last runs of their command
    # (`History.last_kills`): `(job id, shard id)` -> those runs.
    too_large_runs: dict[tuple[str, str], tuple[tuple[float, float], ...]] = field(default_factory=dict)
    # Of `host_builds`, those that come by archive (only with `plan(fetch_from=...)`): `(job id,
    # build shard id, host)` -> the host whose outputs are packed. Not named: built there.
    fetch: dict[tuple[str, str, str], str] = field(default_factory=dict)
    # The packs this tick's fetches need that are not packed nor asked for: each `(job id, build
    # shard id, source host)` once.
    packs: list[tuple[str, str, str]] = field(default_factory=list)
    # Each ready shard placed this tick: (job id, shard id) -> its placement (`CandidateShard.placed`).
    placed: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    # The builds this tick's placed shards of the job's own (not bound build instances) need on
    # their hosts and that are not there: each `(job id, build shard id, host)`. A build asked
    # for on a host that is not among them and not started there is withdrawn (the dispatcher's
    # `_withdraw_builds`), so an abandoned chain withdraws in one tick.
    wanted: set[tuple[str, str, str]] = field(default_factory=set)
    # Since when each of `wanted` is waited for: the `ready_at` of the oldest of those shards. The
    # build's row there takes it, so it is ordered and ages as that shard does.
    wanted_since: dict[tuple[str, str, str], float] = field(default_factory=dict)
    # For the log only: the shards placed on another host than the last plan's (`plan(planned=...)`)
    # and away from a build asked for or running there (`_Placement._leaves_build`), each
    # `(job id, shard id, that host, the one placed on now, why it left)` (`_Placement._left_why`);
    # the others, counted by that reason.
    replans: list[tuple[str, str, str, str, str]] = field(default_factory=list)
    replans_other: dict[str, int] = field(default_factory=dict)
    # The ready shards this plan left where an earlier one had placed them (`_Placement._leave`).
    left: dict[tuple[str, str], CandidateShard] = field(default_factory=dict)
    # Where each shard placed and not started waits, for the next plan (`plan(last_placed=...)`).
    waiting_on: dict[tuple[str, str], LastPlacement] = field(default_factory=dict)
    # For the log only: how many ready shards the placement pass placed, and how many of the ready
    # times it computed for them had a build missing (`_Placement._ready_s`).
    placed_touched: int = 0
    ready_missing: int = 0
    # For the log only: how many shards that wait have no placement although the pass went through them.
    # None should; one that has is no part of `waiting_on`, so the next plan places it.
    placed_unknown: int = 0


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
    families: Sequence[str | None] | None = None,
) -> tuple[float, float, float]:
    """`(committed, typical pending, tail pending)` from `_smaller_commitment`.

    The pending pair is the side the host committed. The tree charge is in
    `committed` only, as `mapped_tree_charge` adds it, and is not scaled by
    `pending_factor`. `families`: the key family of each item (`committed_mem_gib`)."""
    stage2_items: list[tuple[float, ...]] = []
    today_items: list[tuple[float, ...]] = []
    split = False
    for item in items:
        stage2, today, item_split = _item_sides(item)
        stage2_items.append(stage2)
        today_items.append(today)
        split = split or item_split
    stage2, stage2_typ, stage2_tail = committed_mem_gib(stage2_items, pending_factor=pending_factor, families=families)
    stage2 += mapped_tree_charge(parts)
    if not split:
        return stage2, stage2_typ, stage2_tail
    today, today_typ, today_tail = committed_mem_gib(today_items, pending_factor=pending_factor, families=families)
    if stage2 < today:
        return stage2, stage2_typ, stage2_tail
    return today, today_typ, today_tail


def _committed_with_charge(
    items: list[tuple[float, ...]],
    parts: Any,
    pending_factor: float,
    families: Sequence[str | None] | None = None,
) -> float:
    """`host_commitment`'s committed memory."""
    return host_commitment(items, parts, pending_factor, families)[0]


# The tails of a key family on a host: `(held, today)`, the summed tails of its shards' reservations
# admission holds and of their combined ones (`_item_sides`); equal where no shard is split.
FamilyTails = tuple[float, float]


def _merged_tails(
    have: Mapping[str, FamilyTails], other: Mapping[str, FamilyTails],
) -> tuple[Mapping[str, FamilyTails], float, float]:
    """The tails of two loads on one host, `(tail per family, growth of the squared held tails,
    growth of the squared today tails)`: a family in both adds its tails linearly, so each square
    grows by the cross term `2 * have * other`. `plus` does the common case, one shard's family, in line."""
    if not other:
        return have, 0.0, 0.0
    if not have:
        return other, 0.0, 0.0
    small, large = (other, have) if len(other) <= len(have) else (have, other)
    merged = dict(large)
    cross = today_cross = 0.0
    for family, (tail, today) in small.items():
        held = merged.get(family)
        if held is None:
            merged[family] = (tail, today)
        else:
            merged[family] = (held[0] + tail, held[1] + today)
            cross += 2.0 * held[0] * tail
            today_cross += 2.0 * held[1] * today
    return merged, cross, today_cross


def _merged_mapped(
    have: Mapping[str, tuple[float, float]], other: Mapping[str, tuple[float, float]],
) -> Mapping[str, tuple[float, float]]:
    """Each checkout's largest expected and resident size over two loads (`mapped_tree_charge`);
    `have` itself when `other` raises none."""
    for checkout, (expected, resident) in other.items():
        held = have.get(checkout)
        if held is None or expected > held[0] or resident > held[1]:
            have = {**have, checkout: (expected, resident) if held is None
                    else (max(expected, held[0]), max(resident, held[1]))}
    return have


def _tails_cross(have: Mapping[str, FamilyTails], other: Mapping[str, FamilyTails]) -> tuple[float, float]:
    """What the squared tails, held and today, grow by when two loads share a host: twice the
    product of the tails of each key family in both (`_merged_tails`)."""
    if not have or not other:
        return 0.0, 0.0
    small, large = (other, have) if len(other) <= len(have) else (have, other)
    cross = today_cross = 0.0
    for family, (tail, today) in small.items():
        held = large.get(family)
        if held is not None:
            cross += 2.0 * held[0] * tail
            today_cross += 2.0 * held[1] * today
    return cross, today_cross


def _commitment(
    linear: float, typical: float, tail_sq: float, today_linear: float, today_typical: float,
    today_tail_sq: float, mapped: Mapping[str, tuple[float, float]], split: bool,
) -> float:
    """What the host commits for a load's sums (`host_commitment`): the private reservations
    with the tree charge, or the combined ones where they are smaller."""
    held = _mem_total(linear, typical, tail_sq)
    held += sum(max(0.0, expected - resident) for expected, resident in mapped.values())
    return _smaller_commitment(_mem_total(today_linear, today_typical, today_tail_sq), held, split=split)


_new_tuple = tuple.__new__


class _MemLoad(NamedTuple):
    """The memory a set of shards commits on a host, as sums a shard is added to in O(1): what
    `host_commitment` computes from the whole list, for the checks a tick makes per waiting shard.
    `linear`, `typical` and `tail_sq` are `_mem_terms` summed over the reservations admission
    holds, `today_*` over the combined ones (`_item_sides`); `mapped` is each checkout's largest
    expected and resident size (`mapped_tree_charge`), shared between loads and never changed.
    `tail_sq` is the sum of squared tails: of each key family (its shards' tails added linearly,
    kept in `tails`, shared and never changed) and of each shard that has none (`committed_mem_gib`).
    Where no shard is split, `today_tail_sq` is `tail_sq`."""

    linear: float = 0.0
    typical: float = 0.0
    tail_sq: float = 0.0
    today_linear: float = 0.0
    today_typical: float = 0.0
    today_tail_sq: float = 0.0
    split: bool = False
    mapped: Mapping[str, tuple[float, float]] = MappingProxyType({})
    tails: Mapping[str, FamilyTails] = MappingProxyType({})

    @classmethod
    def of(cls, items: Iterable[tuple[float, ...]], parts: Iterable[MappedPart], pending_factor: float,
           families: Iterable[str | None] | None = None) -> _MemLoad:
        """The load of shards given as their memory items, mapped parts and key families, in one order."""
        load = cls()
        if families is None:
            for item, part in zip(items, parts, strict=True):
                load = load.plus(cls.one(item, part, pending_factor))
            return load
        for item, part, family in zip(items, parts, families, strict=True):
            load = load.plus(cls.one(item, part, pending_factor, family))
        return load

    @classmethod
    def one(cls, item: tuple[float, ...], part: MappedPart, pending_factor: float,
            family: str | None = None) -> _MemLoad:
        """One shard's load, `family` its key family (None or empty: its own)."""
        pf = max(0.0, pending_factor)
        held, today, split = _item_sides(item)
        lin, typ, tail = _mem_terms(held, pf)
        if split:
            t_lin, t_typ, t_tail = _mem_terms(today, pf)
        else:
            t_lin, t_typ, t_tail = lin, typ, tail
        tails = {family: (tail, t_tail)} if family and (tail > 0.0 or t_tail > 0.0) else MappingProxyType({})
        checkout, expected, resident = part
        mapped = {checkout: (float(expected), float(resident or 0.0))} if checkout and expected is not None else {}
        return cls(lin, typ, tail * tail, t_lin, t_typ, t_tail * t_tail, split, mapped, tails)

    def plus(self, other: _MemLoad) -> _MemLoad:
        """Both loads on one host. O(1), and O(checkouts) when `other` raises a checkout's sizes,
        O(families) when `other` has a tail of a key family."""
        mapped = _merged_mapped(self.mapped, other.mapped) if other.mapped else self.mapped
        tails, added = self.tails, other.tails
        tail_sq, today_tail_sq = self.tail_sq + other.tail_sq, self.today_tail_sq + other.today_tail_sq
        if added:  # the shards of a family in both add their tails: each square grows by the cross term
            if not tails:
                tails = added
            elif len(added) == 1:  # a shard's, the common case (`_merged_tails`)
                (family, (tail, today)), = added.items()
                held = tails.get(family)
                if held is None:
                    tails = {**tails, family: (tail, today)}
                else:
                    tails = {**tails, family: (held[0] + tail, held[1] + today)}
                    tail_sq += 2.0 * held[0] * tail
                    today_tail_sq += 2.0 * held[1] * today
            else:
                tails, cross, today_cross = _merged_tails(tails, added)
                tail_sq += cross
                today_tail_sq += today_cross
        # Not `_MemLoad(...)`: its generated `__new__` costs more than the rest of this method.
        return _new_tuple(_MemLoad, (self.linear + other.linear, self.typical + other.typical, tail_sq,
                                     self.today_linear + other.today_linear,
                                     self.today_typical + other.today_typical, today_tail_sq,
                                     self.split or other.split, mapped, tails))

    @property
    def committed_gib(self) -> float:
        """The memory the host commits for it (`host_commitment`). O(checkouts)."""
        return _commitment(self.linear, self.typical, self.tail_sq, self.today_linear, self.today_typical,
                           self.today_tail_sq, self.mapped, self.split)

    def committed_with(self, other: _MemLoad) -> float:
        """`self.plus(other).committed_gib`, without the sum's maps: what admission asks of each
        waiting shard on each host, where only the number is kept."""
        cross, today_cross = _tails_cross(self.tails, other.tails)
        return _commitment(self.linear + other.linear, self.typical + other.typical,
                           self.tail_sq + other.tail_sq + cross,
                           self.today_linear + other.today_linear, self.today_typical + other.today_typical,
                           self.today_tail_sq + other.today_tail_sq + today_cross,
                           _merged_mapped(self.mapped, other.mapped), self.split or other.split)

    def may_admit_more_than(self, before: _MemLoad) -> bool:
        """Whether a shard `before` refused may fit beside this load, which is `before` and one more
        shard: it commits less, or its first split reservation makes the smaller sum count from now
        on (`_smaller_commitment`), which can lower what another shard adds even where this load
        itself commits more."""
        return self.committed_gib < before.committed_gib or (self.split and not before.split)


def _over_cores(cand: CandidateShard, worker: str | None, cpu_avail: float, running_count: int) -> bool:
    """Whether `cand` has fewer cores free on `worker` than its estimate there. A host where nothing
    runs takes it whatever it needs, and an apply never waits for cores (`APPLY_CORES`)."""
    return cand.est_on(worker).cores > cpu_avail and running_count > 0 and not cand.spec.get("apply")


def _row_start_cores(cores: float) -> float:
    """The free cores on which a build's instance row priced with `cores` starts: half of them,
    rounded up, at least 1 (`ROW_START_SHARE`)."""
    return max(1.0, float(math.ceil(cores * ROW_START_SHARE)))


def _backpressure_holds(backpressure: str | None, cand: CandidateShard) -> bool:
    """Whether worker `backpressure` holds `cand`: CPU throttling does not hold an apply, while
    memory reclaim, swapping and preemption backpressure still do."""
    return backpressure is not None and not (backpressure == "cpu_throttled" and cand.spec.get("apply"))


def _check_admission(
    cand: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    load: _MemLoad,
    active_writes: list[tuple[WriteScope, list[str]]],
    running_pools: dict[str, int],
    total_running_count: int,
    cfg: QueueConfig,
    cand_write_scope: WriteScope,
    worker_running_count: int | None = None,
    worker_exclusive: int = 0,
    rows_over: int = 0,
    worker: str | None = None,
    cand_load: _MemLoad | None = None,
    oversize: Callable[[CandidateShard, str | None], bool] | None = None,
) -> str | None:
    """Why `cand` may not start on `worker` (its estimate there) beside the shards of `load`, None
    when it may. `cand_load` is its own load there (`load_on`), made here when not given.
    `rows_over`: the build rows running there that started with fewer cores free than they count with.
    `oversize`: whether its memory fits no host that may run it even when empty, and this is the one
    with the most room (`_Plan._oversize`): it starts here once nothing else runs. Asked only of an
    empty host whose room it exceeds."""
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
    if cand.writes or cand.fetched:
        writes = cand.writes_on(None if cand_write_scope is None else cand_write_scope[1])
        for scope, ws in active_writes:
            if _write_sets_conflict(cand_write_scope, writes, scope, ws):
                return "writes"
    if cand_load is None:
        cand_load = load_on(cand, worker, cfg)
    if load.committed_with(cand_load) > avail_room_gib:
        if w_count > 0 or oversize is None or not oversize(cand, worker):
            return "mem"
    if _over_cores(cand, worker, cpu_avail, w_count) and not (
            cpu_avail >= _row_start_cores(cand.est_on(worker).cores) and rows_over < ROWS_OVER_CORES
            and cand.spec.get("instance_of") and cand.spec.get("kind") == "build" and not cand.spec.get("archive")):
        return "cpu"
    return None


def _fits_beside(
    cand: CandidateShard,
    held: CandidateShard,
    *,
    cpu_avail: float,
    avail_room_gib: float,
    load: _MemLoad,
    running_pools: dict[str, int],
    worker_running_count: int,
    worker_exclusive: int,
    cfg: QueueConfig,
    worker: str | None = None,
) -> bool:
    """Whether `held` would still find its CPU, memory and pools on this worker (`worker`, by which
    both are estimated) with `cand` running there (`worker_running_count` / `worker_exclusive`: the
    worker's running shards and exclusive units). An apply is not asked for CPU (`APPLY_CORES`)."""
    pools_after = dict(running_pools)
    for name, need in (cand.spec.get("pools") or {}).items():
        pools_after[name] = pools_after.get(name, 0) + need
    both = load.plus(load_on(cand, worker, cfg)).plus(load_on(held, worker, cfg))
    return (
        (bool(cand.spec.get("apply")) or cand.est_on(worker).cores + held.est_on(worker).cores <= cpu_avail)
        and both.committed_gib <= avail_room_gib
        and _pool_conflict(
            held.spec.get("pools") or {},
            pools_after,
            cfg,
            host_running_count=worker_running_count + 1,
            host_exclusive=worker_exclusive + (cand.spec.get("pools") or {}).get("exclusive", 0),
        )
        is None
    )


def _as_running(
    c: CandidateShard, worker: str, now: float, upstream_reads: list[str] | None = None,
) -> RunningShardView:
    """`c`, which starts on `worker` now, as a running shard there: it uses no memory yet."""
    est = c.est_on(worker)
    checkout, mapped_gib, _ = candidate_mapped(c, worker=worker)
    return RunningShardView(
        job_id=c.job_id, shard_id=c.shard_id, who=c.who, team=c.team, prio=c.prio, writes=c.writes_on(worker),
        reads=c.reads_on(worker), is_build=c.is_build, is_fetch=c.is_fetch,
        upstream_reads=list(upstream_reads) if upstream_reads else [],
        pools=dict(c.spec.get("pools") or {}), bound_gib=est.bound_gib, typical_gib=est.typical_gib, mean_gib=est.mean_gib,
        combined_typical_gib=est.combined_typical_gib, combined_bound_gib=est.combined_bound_gib,
        combined_mean_gib=est.combined_mean_gib, checkout=checkout, mapped_gib=mapped_gib, mem_gib=0.0,
        counted_cores=est.cores, started_at=now, expected_s=est.expected_s, worker=worker, checkout_key=c.checkout_key,
        key_family=c.key_family)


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
    held_upstream: list[str] = (),
) -> float:
    """EASY shadow time: how long until enough running shards have ended for `held` to start on
    `worker` (its estimate there), using unclamped CPU/memory deficits and the same statistical
    commitment model as admission. Without placement's least remaining time (`LEAST_REMAINING_S`):
    with it no hold's shadow is shorter, and every shard of 5 s or less passes it for ever."""
    if not running:
        return 30.0
    pending = sorted(running, key=lambda r: r.remaining_s(now, 0.0))
    held_mapped = held_part if held_part is not None else (None, None, 0.0)
    cpu, room, t = cpu_avail_raw, avail_room_gib, 0.0
    for i, r in enumerate(pending):
        rem_items = [running_mem_item(p, now, cfg) for p in pending[i:]]
        parts = [(p.checkout, p.mapped_gib, p.mapped_resident_gib) for p in pending[i:]]
        need_committed = _committed_with_charge(
            [*rem_items, held.item_on(worker)], [*parts, held_mapped], cfg.mem_pending_factor,
            [*(p.key_family for p in pending[i:]), held.key_family],
        )
        if (
            (held.est_on(worker).cores <= cpu or held.spec.get("apply"))
            and need_committed <= room
            and not any(_files_conflict(held, held_write_scope, p, held_upstream) for p in pending[i:])
        ):
            break
        t = r.remaining_s(now, 0.0)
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


def load_on(cand: CandidateShard, worker: str | None, cfg: QueueConfig) -> _MemLoad:
    """`cand`'s own memory load when it starts on `worker`, from its estimate there; kept with the
    estimates for the plan."""
    got = cand._loads.get(worker)
    if got is None:
        got = cand._loads[worker] = _MemLoad.one(cand.item_on(worker), candidate_mapped(cand, worker=worker),
                                                 cfg.mem_pending_factor, cand.key_family)
    return got


@dataclass
class _WorkerState:
    name: str
    allow_exclusive: bool
    cpu_budget: float
    cpu_avail_raw: float
    cpu_avail: float
    avail_room_gib: float
    load: _MemLoad  # of the shards running here, incl. starts this tick
    running: list[RunningShardView]
    running_count: int
    backpressure: str | None
    max_starts: int
    exclusive_running: int = 0  # exclusive pool units running here, incl. starts this tick
    rows_over: int = 0  # the shards running here with `over_cores`; one that starts so leaves no core free for another
    applies: int = 0  # the apply rows running here, incl. starts this tick (`APPLIES_PER_HOST`)
    draining: bool = False  # may run the waiting lead exclusive shard: drains for it
    starts: int = 0
    # The shards this plan starts here, as running ones: a hold's shadow time counts them.
    started: list[RunningShardView] = field(default_factory=list)
    checkouts: bool = False
    capabilities: frozenset[str] = frozenset()
    only: frozenset[str] = frozenset()
    max_room_gib: float | None = None  # `WorkerView.max_room_gib`
    shard_cpu_cap_factor: float = 0.0  # `WorkerView.shard_cpu_cap_factor`
    pressure_reserve_gib: float = 0.0
    mem_capped: bool = False  # `WorkerView.mem_capped`
    pressure_waits: set[tuple[str, str]] = field(default_factory=set)

    def waits_for_pressure(self, c: CandidateShard) -> bool:
        return bool(self.pressure_waits) and (c.job_id, c.shard_id) in self.pressure_waits

    @property
    def host(self) -> str:
        """Its name in a job's placement."""
        return self.name

    @functools.cached_property
    def total_room_gib(self) -> float:
        """Its room once the shards running at the start of the plan have ended."""
        # Physical capacity still decides too-large failures and the single oversize host.
        return self.avail_room_gib + self.pressure_reserve_gib + sum(r.mem_gib for r in self.running)

    def pressure_blocks(self, cand: CandidateShard, cfg: QueueConfig) -> bool:
        """No amount of draining could admit it while the reserve is active."""
        return (self.pressure_reserve_gib > 0
                and load_on(cand, self.name, cfg).committed_gib > self.total_room_gib - self.pressure_reserve_gib)

    def fits_when_empty(self, cand: CandidateShard, cfg: QueueConfig) -> bool:
        """Whether the memory `cand` reserves fits here once the running shards have ended."""
        return load_on(cand, self.name, cfg).committed_gib <= self.total_room_gib

    def eligible(self, cand: CandidateShard) -> bool:
        return self.ineligible_reason(cand, cand.target) is None

    def ineligible_reason(self, cand: CandidateShard, target: str | None, *, pins: bool = True) -> str | None:
        """Why `cand`, to start on `target` (None: anywhere), may not start here whatever the
        load, None when it may (the reasons `PlanResult.host_waits` counts). Not `pins`: as if
        its job had no pin."""
        # On a worker every shard runs in a checkout of its job's commit.
        if not cand.has_commit:
            return "no-commit"
        if not self.checkouts:
            return "no-checkouts"
        if self.host in cand.tree_unusable:
            return "tree-unusable"
        if not cand.requires <= self.capabilities:  # one set inclusion
            return "needs:" + ",".join(sorted(cand.requires - self.capabilities))
        if (cand.spec.get("pools") or {}).get("exclusive", 0) > 0 and not self.allow_exclusive:
            return "no-exclusive"
        if target is not None:  # bound here: a build a shard placed here needs, whatever `only` says
            return None if self.host == target else "bound-to-other-host"
        if pins and cand.pin is not None and self.host != cand.pin:
            return "pinned-to-other-host"
        if self.only and not cand.requires & self.only:
            return f"only:{self.host}:" + ",".join(sorted(self.only))
        return None


@dataclass(frozen=True)
class _WorkEnd:
    """One predicted end in a host's memory walk. `freed_gib` is the measured memory a running
    shard returns to the host's room; work placed earlier in the pass has not used host memory yet.
    Nonnegative freed memory keeps the room monotone for the binary search in `_memory_s`."""
    at_s: float
    mem_item: tuple[float, ...]
    part: tuple[str | None, float | None, float]
    freed_gib: float = 0.0
    family: str | None = None  # its key family (`_MemLoad.one`)

    def __post_init__(self) -> None:
        if not self.freed_gib >= 0.0:
            raise ValueError("freed_gib must be nonnegative")


@dataclass
class _WalkChunk:
    """Up to `_MemWalk.CHUNK` consecutive ends of a memory walk: `left[j]` is the load of its ends from
    `j` on, `freed[j]` the memory those before `j` free (one entry more than ends)."""
    ends: list[_WorkEnd]
    loads: list[_MemLoad]
    left: list[_MemLoad] = field(default_factory=list)
    freed: list[float] = field(default_factory=list)

    def sums(self) -> _WalkChunk:
        left = [_MemLoad()]
        for load in reversed(self.loads):
            left.append(left[-1].plus(load))
        left.reverse()
        self.left = left
        self.freed = list(itertools.accumulate((e.freed_gib for e in self.ends), initial=0.0))
        return self


class _MemWalk:
    """The memory of a host over the predicted ends of the work ahead on it, for `_memory_s`: the room
    and the load left at each step, now and after each distinct end. Every candidate asks each host for it and
    every placement adds an end, so neither may cost the whole work W: the ends are kept in chunks,
    each with its own sums. An answer is a lookup of its chunk (O(log W)) and one addition; an end
    added sums its chunk again and the totals over the chunks, O(CHUNK + W / CHUNK)."""

    CHUNK = 64

    def __init__(self, room_gib: float, work: Iterable[_WorkEnd], pending_factor: float) -> None:
        self.room_gib = room_gib
        self.pf = pending_factor
        ends = sorted(work, key=lambda e: e.at_s)
        loads = [_MemLoad.one(e.mem_item, e.part, pending_factor, e.family) for e in ends]
        half = self.CHUNK // 2
        self.chunks = [_WalkChunk(ends[i:i + half], loads[i:i + half]).sums() for i in range(0, len(ends), half)]
        self.times = sorted({e.at_s for e in ends})
        self.steps: dict[int, tuple[float, float, int, _MemLoad]] = {}  # `step`, until the next `add`
        self._total()

    def __len__(self) -> int:
        """How many steps: now, and each distinct end."""
        return len(self.times) + 1

    def _total(self) -> None:
        """The sums over the chunks: before each, the ends and the memory freed; after each, the load."""
        self.starts = list(itertools.accumulate((len(c.ends) for c in self.chunks), initial=0))
        self.freed = list(itertools.accumulate((c.freed[-1] for c in self.chunks), initial=0.0))
        after = [_MemLoad()]
        for c in reversed(self.chunks[1:]):
            after.append(after[-1].plus(c.left[0]))
        after.reverse()
        self.after = after

    def _chunk_at(self, at_s: float) -> int:
        """The last chunk with an end at `at_s` or before, else the first."""
        return max(0, bisect.bisect_right(self.chunks, at_s, key=lambda c: c.ends[0].at_s) - 1)

    def add(self, end: _WorkEnd) -> None:
        """Add one end, after those at the same time."""
        self.steps.clear()
        load = _MemLoad.one(end.mem_item, end.part, self.pf, end.family)
        t = bisect.bisect_left(self.times, end.at_s)
        if t == len(self.times) or self.times[t] != end.at_s:
            self.times.insert(t, end.at_s)
        if not self.chunks:
            self.chunks.append(_WalkChunk([end], [load]).sums())
            self._total()
            return
        i = self._chunk_at(end.at_s)
        chunk = self.chunks[i]
        at = bisect.bisect_right(chunk.ends, end.at_s, key=lambda e: e.at_s)
        chunk.ends.insert(at, end)
        chunk.loads.insert(at, load)
        if len(chunk.ends) > self.CHUNK:
            half = len(chunk.ends) // 2
            self.chunks.insert(i + 1, _WalkChunk(chunk.ends[half:], chunk.loads[half:]).sums())
            del chunk.ends[half:], chunk.loads[half:]
        chunk.sums()
        self._total()

    def step(self, n: int) -> tuple[float, float, int, _MemLoad]:
        """Step `n` (0: now, else after the `n`-th distinct end): when it is, the room, how many
        shards are left and their load. Kept until the next end is added: the searches of the
        candidates between two placements on a host begin at the same steps."""
        got = self.steps.get(n)
        if got is None:
            got = self.steps[n] = self._step(n)
        return got

    def _step(self, n: int) -> tuple[float, float, int, _MemLoad]:
        if not self.chunks:
            return 0.0, self.room_gib, 0, _MemLoad()
        at_s = self.times[n - 1] if n else 0.0
        i = self._chunk_at(at_s) if n else 0
        chunk = self.chunks[i]
        j = bisect.bisect_right(chunk.ends, at_s, key=lambda e: e.at_s) if n else 0
        return (at_s, self.room_gib + self.freed[i] + chunk.freed[j], self.starts[-1] - self.starts[i] - j,
                chunk.left[j].plus(self.after[i]))


def _memory_s(w: _WorkerState | WorkerView, c: CandidateShard, *, walk: _MemWalk, cfg: QueueConfig,
              others_s: float = -math.inf,
              oversize: Callable[[CandidateShard, str | None], bool] | None = None) -> float:
    """The first predicted end at which admission accepts `c` on `w` for memory, or 0 if it does
    now. Core drain supplies the CPU term separately; the memory check is admission's own.
    `oversize`: as `_check_admission` takes it.
    `others_s`: when `c` could start there but for memory. An accepting end at or before it ends
    the search: what is left of it could only find an earlier one, and `c` starts at `others_s`
    either way. For most of a backlog that is the first end looked at.

    Ended work frees room and commits nothing, so the search takes admission as monotone over the
    steps. (Not strictly: a checkout's resident size, which lowers the charge of the others mapping
    it, ends with the shard that holds it.) Binary search makes O(log W) admission checks instead
    of O(W), each over sums (`_MemWalk`), not over the work left."""
    own = load_on(c, w.name, cfg)
    write_scope = c.write_scope(w.name)
    low, high, first = 0, len(walk) - 1, math.inf
    while low <= high:
        mid = (low + high) // 2
        at_s, room, left, load = walk.step(mid)
        why = _check_admission(
            c,
            cpu_avail=math.inf,
            avail_room_gib=room,
            load=load,
            active_writes=[],
            cand_write_scope=write_scope,
            running_pools={},
            total_running_count=left,
            worker_running_count=left,
            cfg=cfg,
            worker=w.name,
            cand_load=own,
            oversize=None if w.pressure_reserve_gib else oversize,
        )
        if why is None:
            first, high = at_s, mid - 1
            if at_s <= others_s:
                break
        else:
            low = mid + 1
    return first


def _exclusive_units(running: list[RunningShardView]) -> int:
    return sum(r.pools.get("exclusive", 0) for r in running)


def _secs(s: float) -> float | None:
    """Seconds as the plan reports them: rounded, None for never (infinity)."""
    return None if math.isinf(s) else round(s, 1)


def _worker_headroom_score(ws: _WorkerState, cand: CandidateShard, cfg: QueueConfig) -> tuple[float, float]:
    """Higher score = better host to place `cand` (balances proportional CPU & RAM slack)."""
    cpu_after = max(0.0, ws.cpu_avail - cand.est_on(ws.name).cores)
    cpu_ratio = cpu_after / max(1.0, ws.cpu_budget)
    mem_after = max(0.0, ws.avail_room_gib - ws.load.committed_with(load_on(cand, ws.name, cfg)))
    mem_ratio = mem_after / max(1.0, ws.avail_room_gib)
    return (round(min(cpu_ratio, mem_ratio), 6), round(cpu_ratio + mem_ratio, 6))


def build_outputs(
    jobs: list[dict[str, Any]], running: list[RunningShardView], now: float,
) -> Callable[[str, str, str], tuple[str, float | None] | None]:
    """Where the jobs' build outputs are, from their `build_hosts` rows: `(job id, build shard id,
    host)` -> `("done", 0.0)`, `("running", its remaining seconds)` (by the running shard that
    builds them), `("pending", None)` (asked for there, not started, or its run not seen
    running), `("failed", None)` (it failed there: never), or None (not there)."""
    remaining = {(r.job_id, r.shard_id): r.remaining_s(now) for r in running}
    rows = {(j["id"], r["build_id"], r["host"]): r for j in jobs for r in j.get("build_hosts") or []}

    def state(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
        row = rows.get((job_id, build, host))
        if row is None:
            return None
        if row["state"] == "running":
            left = remaining.get((job_id, row["run"]))
            return ("running", left) if left is not None else ("pending", None)
        return (row["state"], 0.0 if row["state"] == "done" else None)

    return state


@dataclass
class _Holder:
    """The shard room is held for (`_Plan._aged_hold`), as the phases of one plan hand it on."""

    last: AgedHold | None = None  # the last plan's hold (`plan(last_hold=...)`)
    # From placement, of the shard of `last`: why it lost the host it holds on (None: it stays
    # there), and the other hosts that may run it and have its builds.
    lost_why: str | None = None
    others: list[_WorkerState] = field(default_factory=list)
    # Of the shard this plan holds for: the rows on its host of the builds it waits for
    # (`_Placement.hold`). While they wait, they are the hold (`_Hold`).
    builds: frozenset[str] = frozenset()


@dataclass
class _Reached:
    """The sizes attempts had reached when their host's memory ended them (`plan(reached=...)`), and
    what follows for where each shard may start."""
    gib: Mapping[tuple[str, str], float]  # by `size_key`
    hosts_away: bool  # `plan(hosts_away=...)`
    rooms_watched: bool = False  # `plan(rooms_watched=...)`
    hosts_of: dict[tuple[str, str], tuple[frozenset[str], str | None]] = field(default_factory=dict)  # `_memory_hosts`

    def of(self, job_id: str, sid: str, spec: dict[str, Any]) -> float:
        """The largest size an attempt of this shard had reached (0: none): it reserves at least that
        on every host, and starts nowhere with less room."""
        return self.gib.get(size_key(job_id, sid, spec), 0.0) if self.gib else 0.0


# Neither `_Plan` nor `CandidateShard` may have 30 fields: from there on Python keeps an instance's
# attributes in a dict of its own, and every read of one costs a third more (a plan of 1,400 waiting
# shards 3 ms).
@dataclass
class _Plan:
    """One plan's state (`plan`): its inputs, and what its phases hand on, in their order:
    `_candidates`, `_admission` (the exclusive drain and the job cap), placement (`_Placement`),
    picking (`_aged_hold`, then `_fair_share`). A field is set by the phase that names it and read
    by those after it."""

    # The inputs (`plan`'s arguments).
    jobs: list[dict[str, Any]]
    running: list[RunningShardView]
    accounts: Accounts
    history: History
    cfg: QueueConfig
    now: float
    hold_allow: set[str] | None
    estimate: Callable[[CandidateShard, str | None], PlanEstimate] | None
    fetch_from: Callable[[str, str, str], tuple[str, float | None] | None] | None
    # Each online worker's capacity, which picking lowers by each start it commits there.
    worker_states: list[_WorkerState]
    jobs_by_id: dict[str, dict[str, Any]]
    # The result: every phase adds to it.
    res: PlanResult = field(default_factory=PlanResult)
    # Each job's checkout and build keys, once per plan (`job_keys`): for the candidates and the
    # shards placement estimates.
    keys_of: dict[str, JobKeys] = field(default_factory=dict)
    # The ready shards that may start, as `_candidates` found them: the host-waits summary counts
    # all of them.
    ready_cands: list[CandidateShard] = field(default_factory=list)
    # Of them, those not held back by an exclusive drain (`_admission` removes the others):
    # placement estimates them.
    candidates: list[CandidateShard] = field(default_factory=list)
    # Of those, the ones the job cap lets start (`_admission`), less those placement finds no host
    # for: picking starts from them.
    pool_cands: list[CandidateShard] = field(default_factory=list)
    # The exclusive shard the hosts that may run it drain for (`_admission`), and the instance rows
    # of the builds it needs: `_usable` reads them.
    drain_lead: CandidateShard | None = None
    lead_builds: frozenset[str] = frozenset()
    # Each candidate's reason per host from its last admission check (`_pick_worker`), for the log.
    host_why: dict[tuple[str, str], dict[str, str]] = field(default_factory=dict)
    # The shards `PlanResult.mem_waits` names, from the last pass of picking (`_first_admitted`).
    mem_refused: list[CandidateShard] = field(default_factory=list)
    # What picking commits starts against, set up by `_admission` from what runs: the write sets
    # held (by landing tree), the build keys started (by checkout, `CandidateShard.build_key`),
    # the outputs fetched to a host that shards use there, the pool units and the jobs running.
    active_writes: list[tuple[WriteScope, list[str]]] = field(default_factory=list)
    outputs: _OutputsInUse = field(default_factory=lambda: _OutputsInUse())
    keys_started: set[tuple[str | None, str]] = field(default_factory=set)
    running_pools: dict[str, int] = field(default_factory=dict)
    running_jobs: set[str] = field(default_factory=set)
    # The shard room is held for: the last plan's, and what the phases find of it.
    holder: _Holder = field(default_factory=_Holder)
    # The accounts' usage (`Accounts.totals`, from `_admission`) and the provisional debits of the
    # starts committed (`_commit`): the fair-share order of placement and picking (`_fair_order`).
    totals: dict[str, dict[str, float]] = field(default_factory=dict)
    provisional: dict[str, float] = field(default_factory=dict)
    reached: _Reached = field(default_factory=lambda: _Reached({}, False))

    @classmethod
    def of(
        cls,
        *,
        jobs: list[dict[str, Any]],
        running: list[RunningShardView],
        accounts: Accounts,
        history: History,
        cfg: QueueConfig,
        now: float,
        workers: list[WorkerView],
        hold_allow: set[str] | None = None,
        estimate: Callable[[CandidateShard, str | None], PlanEstimate] | None = None,
        fetch_from: Callable[[str, str, str], tuple[str, float | None] | None] | None = None,
        reached: Mapping[tuple[str, str], float] | None = None,
        hosts_away: bool = False,
        rooms_watched: bool = False,
        last_hold: AgedHold | None = None,
    ) -> _Plan:
        """The state of a plan of `plan`'s arguments, before its first phase."""
        worker_states = [
            _WorkerState(
                name=w.name,
                allow_exclusive=bool(w.allow_exclusive),
                cpu_budget=max(1.0, float(w.cpu_budget)),
                cpu_avail_raw=float(w.cpu_budget) - float(w.cpu_used),
                cpu_avail=max(0.0, float(w.cpu_budget) - float(w.cpu_used)),
                avail_room_gib=float(w.avail_room_gib) - w.pressure_reserve_gib,
                pressure_reserve_gib=w.pressure_reserve_gib,
                load=_MemLoad.of((running_mem_item(r, now, cfg) for r in w.running), (r.mapped_part for r in w.running),
                                 cfg.mem_pending_factor, (r.key_family for r in w.running)),
                running=list(w.running),
                running_count=len(w.running),
                backpressure=w.backpressure,
                max_starts=w.max_starts if w.max_starts is not None else cfg.start_limit(),
                exclusive_running=_exclusive_units(w.running),
                rows_over=sum(r.over_cores for r in w.running),
                applies=sum(APPLY_MARK in r.shard_id for r in w.running),
                checkouts=bool(w.checkouts),
                capabilities=frozenset(w.capabilities),
                only=frozenset(w.only),
                max_room_gib=w.max_room_gib,
                shard_cpu_cap_factor=float(w.shard_cpu_cap_factor),
                mem_capped=w.mem_capped,
            )
            for w in workers
        ]
        return cls(jobs=jobs, running=running, accounts=accounts, history=history, cfg=cfg, now=now,
                   hold_allow=hold_allow, estimate=estimate, fetch_from=fetch_from, worker_states=worker_states,
                   jobs_by_id={job["id"]: job for job in jobs}, holder=_Holder(last_hold),
                   reached=_Reached(reached or {}, hosts_away, rooms_watched))

    @property
    def running_count(self) -> int:
        """The number of shards running, with those this plan starts."""
        return len(self.running) + len(self.res.starts)

    def _estimator(self, c: CandidateShard) -> Callable[[str | None], PlanEstimate] | None:
        """The estimate of `c` by worker, reserving at least what an attempt of it had reached, as a
        doubt run where the worker caps its memory (`_doubted`), and under the CPU limit the worker
        sets it. None: its one `est`, which no worker changes."""
        as_is = not self._cpu_cap_factors and not c.spec.get("apply")
        # A kill at its cap is not its failure, so only a shard that may run again is a doubt run.
        # Only a young key can be one: every other keeps the one estimate, without a call per worker.
        doubts = (bool(self._doubt_hosts) and c.spec.get("mem_gib") is None and runs_again(c.spec)
                  and self.history.doubt_size_gib(c.spec) is not None)
        reached = self.reached.of(c.job_id, c.shard_id, c.spec)
        whole: Callable[[str | None], PlanEstimate]
        if self.estimate is None:
            est = c.est
            if est is None or (as_is and not doubts):
                return None
            whole = lambda worker: est
        else:
            got = functools.partial(self.estimate, c)
            whole = got if reached <= 0.0 else lambda worker: got(worker).at_least(reached)
        if doubts:
            cautious = whole
            whole = lambda worker: self._doubted(c, worker, cautious(worker), reached)
        return whole if as_is else lambda worker: self._cpu_capped(c, worker, whole(worker))

    @functools.cached_property
    def _cpu_cap_factors(self) -> dict[str | None, float]:
        """The workers that limit each shard's CPU, with their factors."""
        return {w.name: w.shard_cpu_cap_factor for w in self.worker_states if w.shard_cpu_cap_factor > 0}

    @functools.cached_property
    def _doubt_hosts(self) -> frozenset[str]:
        """The workers that stop a shard at a memory cap of its own: a doubt run may start there."""
        return frozenset(w.name for w in self.worker_states if w.mem_capped) if self.cfg.mem_doubt else frozenset()

    def _doubted(self, c: CandidateShard, worker: str | None, est: PlanEstimate, reached: float) -> PlanEstimate:
        """`est`, an estimate of `c`, on `worker`: a doubt run when its key is young and `worker` caps
        its memory, reserving at least what an attempt of it had `reached`."""
        size = self.history.doubt_size_gib(c.spec) if worker in self._doubt_hosts else None
        if size is None:
            return est
        return est.doubted(max(size, reached), self.history.mem_cap_gib(
            c.spec["key_exact"], c.spec["key_family"], c.spec.get("mem_cap_gib")))

    def _cpu_capped(self, c: CandidateShard, worker: str | None, est: PlanEstimate) -> PlanEstimate:
        """`est`, an estimate of `c`, under the CPU limit `worker` sets it; an apply's with the cores
        every apply counts; an archive's pack or fetch runs without that limit."""
        if c.spec.get("apply"):
            return replace(est, cores=APPLY_CORES)
        if c.spec.get("archive"):
            return est
        return est.cpu_capped(shard_cpu_cap(self._cpu_cap_factors.get(worker, 0.0), c.spec["cores"]))

    def _hosts_of(self, c: CandidateShard) -> list[_WorkerState]:
        """The hosts that may run `c` whatever the load, wherever this plan has placed it."""
        bound = instance_host(c.shard_id) if c.spec.get("instance_of") else None
        return [w for w in self.worker_states if w.ineligible_reason(c, bound) is None]

    def _memory_hosts(self, c: CandidateShard) -> tuple[frozenset[str], str | None]:
        """Where memory lets `c` start: the hosts that may run it whose room holds what it reserves
        once their running shards have ended; when there is none, the one with the most room, where
        it starts once nothing else runs (else it would wait forever), unless an attempt of it
        has already outgrown that room."""
        key = (c.job_id, c.shard_id)
        got = self.reached.hosts_of.get(key)
        if got is None:
            hosts = self._hosts_of(c)
            fit = frozenset(w.name for w in hosts if w.fits_when_empty(c, self.cfg))
            most = None if fit else max(hosts, key=lambda w: w.total_room_gib, default=None)
            least = max(1.0, self.reached.of(c.job_id, c.shard_id, c.spec))
            got = self.reached.hosts_of[key] = (fit, None if most is None or most.total_room_gib < least else most.name)
        return got

    def _oversize(self, c: CandidateShard, worker: str | None) -> bool:
        """Whether `c` fits no host that may run it, and `worker` is the one it is tried on."""
        return self._memory_hosts(c)[1] == worker

    def _admits_when_empty(self, c: CandidateShard, w: _WorkerState) -> bool:
        """Whether admission takes `c` on `w` once its running shards have ended."""
        return not w.pressure_blocks(c, self.cfg) and (w.fits_when_empty(c, self.cfg) or self._oversize(c, w.name))

    def _drop_too_large(self, candidates: list[CandidateShard]) -> list[CandidateShard]:
        """Take out the shards that no host can hold: an attempt of it had reached a size above the
        most room any host that may run it has had lately (`PlanResult.too_large`), or each of the
        last runs of its command had when memory ended it, not long ago (`KILLED_RUNS_AGE_S`). While
        a host is away none is: it may be the one that holds the shard."""
        if self.reached.hosts_away or not (self.reached.gib or self.reached.rooms_watched):
            return candidates
        rooms = {w.name: max(w.total_room_gib, w.max_room_gib or 0.0) for w in self.worker_states}
        least = min(rooms.values(), default=math.inf)
        kept: list[CandidateShard] = []
        for c in candidates:
            reached = self.reached.of(c.job_id, c.shard_id, c.spec)
            runs = self.history.last_kills(c.spec) if self.reached.rooms_watched else ()
            size = min(gib for _, gib in runs) if runs and self.now - runs[-1][0] < KILLED_RUNS_AGE_S else 0.0
            if max(reached, size) <= least:  # every host has had the room
                kept.append(c)
                continue
            most = max((rooms[w.name] for w in self._hosts_of(c)), default=math.inf)
            if max(reached, size) > most:
                self.res.too_large.append((c.job_id, c.shard_id, max(reached, size), most))
                if reached <= most:
                    self.res.too_large_runs[(c.job_id, c.shard_id)] = runs
                self.res.blocked_reasons[(c.job_id, c.shard_id)] = "too-large"
            else:
                kept.append(c)
        return kept

    @staticmethod
    def _pin(job: dict[str, Any]) -> str | None:
        """The worker the job is pinned to."""
        host = (job["manifest"].get("pin") or {}).get("host")
        return None if host is None else str(host)

    def _keys(self, job: dict[str, Any]) -> JobKeys:
        got = self.keys_of.get(job["id"])
        if got is None:
            got = self.keys_of[job["id"]] = job_keys(job)
        return got

    def _candidates(self) -> None:
        """The ready shards that may start (`candidates`): of the jobs queued or running and not
        cancelled, those not held (`hold`) and not waiting for an architect (`approval`), with
        their estimators."""
        # Build ready candidate list
        candidates: list[CandidateShard] = []
        for job in self.jobs:
            if job["state"] not in ("queued", "running") or job.get("cancel_requested"):
                continue
            if self.hold_allow is not None and job["id"] not in self.hold_allow:
                for sh in job["shards"]:
                    if sh["state"] == "ready":
                        self.res.blocked_reasons[(job["id"], sh["shard_id"])] = "hold"
                continue
            spec_by_id = shard_specs(job)
            fetched = fetched_builds(job)
            cancel_shards = set(job.get("cancel_shards") or [])
            has_commit = isinstance(job["manifest"].get("source"), dict)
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
                    self.res.blocked_reasons[(job["id"], sh["shard_id"])] = "approval"
                    continue
                est = (default_plan_estimate(self.history, spec).at_least(self.reached.of(job["id"], sid, spec)) if self.estimate is None
                       else PlanEstimate(0.0, 0.0, None, 0.0, 0.0))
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
                        peak_gib=self.history.mem_peak_gib(spec["key_exact"], spec["key_family"])[0],
                        mean_gib=est.mean_gib,
                        need_cores=est.cores,
                        expected_s=est.expected_s,
                        est=est if self.estimate is None else None,
                        # An instance row runs its build on the host it names.
                        target=instance_host(sid) if spec.get("instance_of") else None,
                        has_commit=has_commit,
                        requires=frozenset(spec.get("requires") or ()),
                        pin=self._pin(job),
                        tree_unusable=frozenset(job.get("tree_unusable") or ()),
                        checkout_key=self._keys(job).scope(spec),
                        writes=[*execution_writes(job, spec), *collided_writes(job, spec)],
                        fetched=fetched_before(job, spec, fetched) if fetched else None,
                        # A build whose checkout other jobs share (`same-key-build` below).
                        build_key=(self._keys(job).builds.get(sh["shard_id"])
                                   if not spec.get("instance_of") else None),
                    )
                )

        ready_cands = list(candidates)
        for c in candidates:
            c.estimator = self._estimator(c)
        self.candidates, self.ready_cands = candidates, ready_cands

    def _admission(self) -> None:
        """Admission of the candidates: the exclusive drain, then the job cap (stage 1); and what
        picking commits starts against."""
        # Exclusive drain: an approved exclusive shard runs only on an empty host, so while one waits
        # nothing of its own class or a lower one starts on a host that may run it (`draining`);
        # otherwise a busy host never empties and the shard waits forever. Such shards still start on
        # other workers, and a strictly higher class starts anywhere. Without a host that may run the
        # lead no worker drains, else the drain would never end.
        drain_lead: CandidateShard | None = None
        lead_builds: frozenset[str] = frozenset()  # the instance rows of the builds the lead needs
        excl = [c for c in self.candidates if (c.spec.get("pools") or {}).get("exclusive", 0) > 0]
        if excl:
            drain_lead = min(excl, key=lambda c: (PRIO_RANK[c.prio], c.ready_at))
            lead_job = self.jobs_by_id[drain_lead.job_id]
            lead_specs = shard_specs(lead_job)
            before = builds_before(lead_specs, drain_lead.shard_id) - builds_without_outputs(lead_job)
            lead_builds = frozenset(sid for sid, sp in lead_specs.items() if sp.get("instance_of") in before)
            for w in self.worker_states:
                w.draining = w.allow_exclusive and w.eligible(drain_lead) and not w.waits_for_pressure(drain_lead)
            self.res.draining = [w.name for w in self.worker_states if w.draining]
        self.drain_lead, self.lead_builds = drain_lead, lead_builds

        # Track mutable global resources as we commit starts in this tick (`_no_host_reason` below reads them)
        self.active_writes = [(r.write_scope(), r.writes) for r in self.running if r.writes]
        self.outputs = _OutputsInUse(
            read=[(r.write_scope(), r.reads) for r in self.running if r.reads],
            written=[(r.write_scope(), r.writes) for r in self.running if r.is_build and r.writes],
            upstream_read=[(r.write_scope(), r.upstream_reads) for r in self.running if r.upstream_reads],
            fetched_written=[(r.write_scope(), r.writes) for r in self.running if r.is_fetch and r.writes])
        # The build keys of the builds this plan starts, by checkout (`CandidateShard.build_key`).
        self.keys_started = set()
        self.running_pools = {}
        for r in self.running:
            for pk, pv in r.pools.items():
                self.running_pools[pk] = self.running_pools.get(pk, 0) + pv
        self.running_jobs = {r.job_id for r in self.running}
        self.totals = self.accounts.totals(self.now)
        self.provisional = {}

        if any(w.draining for w in self.worker_states):
            kept: list[CandidateShard] = []
            for c in self.candidates:
                if any(self._usable(w, c) for w in self.worker_states):
                    kept.append(c)
                else:
                    self.res.blocked_reasons[(c.job_id, c.shard_id)] = self._no_host_reason(c)
            self.candidates = kept

        # Stage 1: Job-cap & class draining (global)
        self.pool_cands, stage1_blocked = _stage1_jobcap_filter(self.candidates, self.running, self.cfg)
        self.res.blocked_reasons.update(stage1_blocked)
        fetch_active = bool(self.outputs.fetched_written) or any(c.is_fetch for c in self.pool_cands)
        self.outputs.fetch_active = fetch_active
        if fetch_active:
            upstream_by_job: dict[str, dict[str, frozenset[str]]] = {}
            for c in self.pool_cands:
                job = self.jobs_by_id[c.job_id]
                umap = upstream_by_job.get(c.job_id)
                if umap is None:
                    umap = upstream_by_job[c.job_id] = builds_upstream(job["manifest"])
                if up := upstream_outputs(job, c.spec, umap):
                    self.outputs.upstream_of[(c.job_id, c.shard_id)] = up

    def _usable(self, w: _WorkerState, c: CandidateShard) -> bool:
        """Whether `c` may start on `w`: eligible there, and `w` is not draining for an exclusive
        shard of `c`'s class or a higher one."""
        if not w.eligible(c) or w.waits_for_pressure(c):
            return False
        return not (
            w.draining
            and self.drain_lead is not None
            and c is not self.drain_lead
            and not (c.job_id == self.drain_lead.job_id and c.shard_id in self.lead_builds)  # the lead waits for them
            and PRIO_RANK[c.prio] >= PRIO_RANK[self.drain_lead.prio]
        )

    def _host_reason(self, c: CandidateShard) -> str | None:
        """Why no host may run `c` whatever the load, None when one may: its pinned host offline
        (`pinned:<host>`) or not taking it (`pinned:<host>:<its reason there>`), else the
        capabilities no online host has (`needs_reason`)."""
        if c.pin is not None:
            pinned = next((w for w in self.worker_states if w.host == c.pin), None)
            name = str(self.jobs_by_id[c.job_id]["manifest"]["pin"]["host"])
            if pinned is None:
                return f"pinned:{name}"
            why = pinned.ineligible_reason(c, c.target)
            return None if why is None else f"pinned:{name}:{why}"
        return needs_reason(c.requires, (w.capabilities for w in self.worker_states))

    def _admission_check(self, w: _WorkerState, cand: CandidateShard) -> str | None:
        """Why `w`'s load does not admit `cand` now (`_check_admission`), None when it does."""
        return self._admission_check_room(w, cand, self._oversize)

    def _admission_check_room(self, w: _WorkerState, cand: CandidateShard,
                              oversize: Callable[[CandidateShard, str | None], bool] | None = None) -> str | None:
        """`_admission_check`; without `oversize`, only room that is there counts."""
        return _check_admission(
            cand,
            cpu_avail=w.cpu_avail,
            avail_room_gib=w.avail_room_gib,
            load=w.load,
            active_writes=self.active_writes,
            cand_write_scope=cand.write_scope(w.host),
            running_pools=self.running_pools,
            total_running_count=self.running_count,
            worker_running_count=w.running_count,
            worker_exclusive=w.exclusive_running,
            rows_over=w.rows_over,
            cfg=self.cfg,
            worker=w.name,
            oversize=None if w.pressure_reserve_gib else oversize,
        )

    def _only_why(self, cand: CandidateShard) -> str | None:
        """When no host may take `cand`: a machine with room for it that takes only shards
        requiring one of its `only` capabilities (`ineligible_reason`) is the reason it names.
        While a host may take it, that host's block is the reason."""
        return next((why for w in self.worker_states
                     if (why := w.ineligible_reason(cand, cand.target) or "").startswith("only:")
                     and not _backpressure_holds(w.backpressure, cand) and self._admission_check(w, cand) is None), None)

    def _no_host_reason(self, c: CandidateShard) -> str:
        """Why `c` is usable (`_usable`) on no host. One that may run it (for a placed shard, the host it
        was placed on) drains for an exclusive shard. When none may, whatever the load: `_host_reason`,
        else an `only` host with room, else no worker."""
        if any(w.eligible(c) for w in self.worker_states):
            return "drain-for-exclusive"
        why = self._host_reason(c)
        if why is None and (why := self._only_why(c)) is not None:
            self.res.only_hosts[(c.job_id, c.shard_id)] = {
                w.host: w.ineligible_reason(c, c.target) or "" for w in self.worker_states}
        return why or "no-worker"

    def _fair_order(self, c: CandidateShard) -> tuple[Any, ...]:
        """Stage 3's order: `high` first, whatever its team has used; then lower usage/weight ratio
        first, then priority, then ready_at."""
        return (
            (c.prio != "high", *self.accounts.fair_key(team=c.team, prio=c.prio, who=c.who, cfg=self.cfg,
                                                       totals=self.totals, provisional=self.provisional)),
            PRIO_RANK[c.prio],
            c.ready_at,
        )

    def _writes_wait(self, cand: CandidateShard, host: str | None) -> float:
        """How long the shards running in `cand`'s landing tree on `host` hold its start by the files they
        write or read (`_files_conflict`), by their predicted remaining time. Those in another job's
        tree, or in the shared workspace when `cand` writes in a host tree, do not delay it."""
        upstream_reads = (self.outputs.upstream_of.get((cand.job_id, cand.shard_id), ())
                          if self.outputs.fetch_active else ())
        if not cand.writes and not cand.fetched and not upstream_reads:
            return 0.0
        scope = cand.write_scope(host)
        return max((r.remaining_s(self.now) for r in self.running
                    if _files_conflict(cand, scope, r, upstream_reads)), default=0.0)

    def _note_first_builds(self) -> None:
        """Once the candidates are placed: the builds that may start on their host go before every shard
        that reads there what they write (`_OutputsInUse.written`), so that no stream of readers keeps
        one waiting. Not one that host refuses whatever ends there, or while it drains for another:
        its readers would wait for a build that does not start."""
        has_fetched = any(c.fetched for c in self.pool_cands)
        has_fetch = any(c.is_fetch for c in self.pool_cands)
        if not has_fetched and not has_fetch:
            return
        for c in self.pool_cands:
            if c.is_build and c.builds_in_s <= 0.0 and any(
                    self._usable(w, c) and self._admits_when_empty(c, w) for w in self.worker_states):
                if has_fetched:
                    self.outputs.written.append((c.write_scope(), c.writes_on(c.target)))
                if c.is_fetch:
                    self.outputs.fetched_written.append((c.write_scope(), c.writes_on(c.target)))
                    self.outputs.fetch_active = True

    def _files_why(self, cand: CandidateShard) -> str | None:
        """What the files `cand` writes and reads on its host wait for: a shard that writes one of its
        paths (`writes`); of a build, the shards that read what it writes (`outputs-read`); of a reader
        of fetched outputs, a build that writes them, running or about to (`outputs-written`); and for
        a fetch replacing outputs, shards downstream of builds writing those paths (`outputs-read` /
        `outputs-written`). None: nothing, or a reader whose builds are not there yet, which starts nowhere."""
        upstream_reads = (self.outputs.upstream_of.get((cand.job_id, cand.shard_id))
                          if self.outputs.fetched_written else None)
        if not cand.writes and not cand.fetched and not upstream_reads:  # most of a backlog
            return None
        scope, writes, reads = cand.write_scope(), cand.writes_on(cand.target), cand.reads_on(cand.target)
        if writes and any(_write_sets_conflict(scope, writes, s, ws) for s, ws in self.active_writes):
            return "writes"
        if cand.is_build and any(_write_sets_conflict(scope, writes, s, rs) for s, rs in self.outputs.read):
            return "outputs-read"
        if cand.is_fetch and self.outputs.upstream_read and any(
                _write_sets_conflict(scope, writes, s, rs) for s, rs in self.outputs.upstream_read):
            return "outputs-read"
        if reads and cand.builds_in_s <= 0.0 and any(
                _write_sets_conflict(scope, reads, s, ws) for s, ws in self.outputs.written):
            return "outputs-written"
        if upstream_reads and self.outputs.fetched_written and cand.builds_in_s <= 0.0 and any(
                _write_sets_conflict(scope, upstream_reads, s, ws) for s, ws in self.outputs.fetched_written):
            return "outputs-written"
        return None

    def _pick_worker(
        self,
        cand: CandidateShard,
        *,
        holds: Collection[tuple[CandidateShard, float]] = (),
    ) -> tuple[_WorkerState | None, str | None]:
        """Choose the best usable worker that can admit `cand`, or return `(None, block_why)`.
        `holds`: the shards room is held for, each with its shadow time."""
        noted = self.host_why[(cand.job_id, cand.shard_id)] = {}  # this check's reasons per host
        cand_pools = cand.spec.get("pools") or {}
        pool_why = _pool_conflict(cand_pools, self.running_pools, self.cfg)
        if pool_why:
            return None, pool_why
        # Per-host exclusive conflicts rank with the pools: before writes, and before each host's
        # backpressure, pacing and holds.
        elig = [w for w in self.worker_states if self._usable(w, cand)]
        excl_whys = [
            _pool_conflict(
                cand_pools,
                self.running_pools,
                self.cfg,
                host_running_count=w.running_count,
                host_exclusive=w.exclusive_running,
            )
            for w in elig
        ]
        if elig and all(excl_whys):
            return None, excl_whys[0]
        if cand.build_key is not None and (cand.checkout_key, cand.build_key) in self.keys_started:
            # Another job's build of the same key starts this tick: this one's outputs come of it.
            return None, "same-key-build"
        files_why = self._files_why(cand)
        if files_why:
            return None, files_why

        if not elig:
            return None, self._no_host_reason(cand)

        admitting: list[_WorkerState] = []
        reasons: list[str] = []

        def refuse(w: _WorkerState, why: str) -> None:
            reasons.append(why)
            noted[w.host] = why

        for w, excl_why in zip(elig, excl_whys):
            if excl_why:
                refuse(w, excl_why)
                continue
            if _backpressure_holds(w.backpressure, cand):
                assert w.backpressure is not None
                refuse(w, w.backpressure)
                continue
            if w.max_starts > 0 and w.starts >= w.max_starts:
                refuse(w, "pace")
                continue
            if cand.spec.get("apply") and w.applies >= APPLIES_PER_HOST:
                refuse(w, "applies")
                continue
            why = self._admission_check(w, cand)
            if why is not None:
                refuse(w, why)
                continue
            # Priority-scoped EASY backfill check only applies on workers also eligible for the held shard.
            # It comes after admission, so that `aged-hold` names only a shard that had room.
            for held_cand, held_shadow in holds:
                if (
                    (cand.job_id, cand.shard_id) != (held_cand.job_id, held_cand.shard_id)
                    and PRIO_RANK[cand.prio] >= PRIO_RANK[held_cand.prio]
                    and self._usable(w, held_cand)
                    and cand.est_on(w.name).expected_s > held_shadow
                    and not _fits_beside(
                        cand,
                        held_cand,
                        cpu_avail=w.cpu_avail,
                        avail_room_gib=w.avail_room_gib,
                        load=w.load,
                        running_pools=self.running_pools,
                        worker_running_count=w.running_count,
                        worker_exclusive=w.exclusive_running,
                        cfg=self.cfg,
                        worker=w.name,
                    )
                ):
                    refuse(w, "aged-hold")
                    break
            else:
                admitting.append(w)

        if admitting and isinstance(cand._on, _KeptEstimates):  # it may start: by its estimate now
            cand._on, cand._loads = {}, {}
            return self._pick_worker(cand, holds=holds)
        if admitting:
            best = max(admitting, key=lambda w: _worker_headroom_score(w, cand, self.cfg))
            return best, None
        for pref in ("aged-hold", "mem", "cpu", "pace"):
            if pref in reasons:
                return None, pref
        return None, (reasons[0] if reasons else "no-worker")

    def _commit(self, c: CandidateShard, w: _WorkerState) -> None:
        c.place(w.name)
        c.worker = w.name
        self.res.starts.append(c)
        if _over_cores(c, w.name, w.cpu_avail, w.running_count):
            c.est = replace(c.est_on(w.name), over_cores=True)
        w.cpu_avail = max(0.0, w.cpu_avail - c.est_on(w.name).cores)
        w.load = w.load.plus(load_on(c, w.name, self.cfg))
        w.running_count += 1
        w.applies += bool(c.spec.get("apply"))
        w.exclusive_running += (c.spec.get("pools") or {}).get("exclusive", 0)
        w.starts += 1
        upstream_reads = (self.outputs.upstream_of.get((c.job_id, c.shard_id))
                          if self.outputs.fetch_active else None)
        w.started.append(_as_running(c, w.name, self.now, upstream_reads))
        if writes := c.writes_on(w.host):
            self.active_writes.append((c.write_scope(w.host), writes))
        if reads := c.reads_on(w.host):
            self.outputs.read.append((c.write_scope(w.host), reads))
        if upstream_reads:
            self.outputs.upstream_read.append((c.write_scope(w.host), upstream_reads))
        if c.is_fetch and writes:
            self.outputs.fetched_written.append((c.write_scope(w.host), writes))
            self.outputs.fetch_active = True
        for pk, pv in (c.spec.get("pools") or {}).items():
            self.running_pools[pk] = self.running_pools.get(pk, 0) + pv
        self.running_jobs.add(c.job_id)
        if c.build_key is not None:
            self.keys_started.add((c.checkout_key, c.build_key))
        # Provisional debit (~1 tick) so one member doesn't grab all slots in one tick
        c_key = f"{c.team}|{c.prio}"
        m_key = f"{c_key}|{c.who.lower()}"
        self.provisional[f"t:{c.team}"] = self.provisional.get(f"t:{c.team}", 0.0) + 5.0
        self.provisional[f"c:{c_key}"] = self.provisional.get(f"c:{c_key}", 0.0) + 5.0
        self.provisional[f"m:{m_key}"] = self.provisional.get(f"m:{m_key}", 0.0) + 5.0

    def _shadow_time_multi(self, holder: CandidateShard) -> float:
        elig = [w for w in self.worker_states if self._usable(w, holder)]
        if not elig:
            return max(30.0, self._writes_wait(holder, holder.target))
        return min(
            max(
                self._writes_wait(holder, w.host),
                _shadow_time(
                    holder,
                    [*w.running, *w.started],
                    self.now,
                    cpu_avail_raw=w.cpu_avail_raw - sum(r.counted_cores for r in w.started),
                    avail_room_gib=w.avail_room_gib,
                    cfg=self.cfg,
                    worker=w.name,
                    held_part=candidate_mapped(holder, worker=w.name),
                    held_write_scope=holder.write_scope(w.host),
                    held_upstream=(self.outputs.upstream_of.get((holder.job_id, holder.shard_id), ())
                                   if self.outputs.fetch_active else ()),
                ),
            )
            for w in elig
        )

    def _may_hold(self, c: CandidateShard) -> bool:
        """Whether room may be held for `c`, an aged shard: a `high` one, or a `medium` one after
        twice `aging_s`; `low` never holds. Room held for one whose memory no host takes now, even
        when empty, would never be used."""
        return ((c.prio == "high" or (c.prio == "medium" and (self.now - c.ready_at) >= 2.0 * self.cfg.aging_s))
                and self._memory_hosts(c) != (frozenset(), None))

    def _aged_check(
        self, c: CandidateShard, holds: Collection[tuple[CandidateShard, float]] = (),
    ) -> tuple[_WorkerState | None, str | None]:
        """Where the aged `c` may start now, or why it may not (`_pick_worker`), beside what
        `_aged_hold` started. One whose builds are not there (`builds_in_s`) starts nowhere."""
        if _at_job_cap(self.running_jobs, self.cfg) and c.job_id not in self.running_jobs:
            return None, "jobcap"
        w, why = self._pick_worker(c, holds=holds)
        if c.builds_in_s <= 0.0:
            return w, why
        self.host_why.pop((c.job_id, c.shard_id), None)  # its reason stays `host-build`
        return None, why or "host-build"

    def _start_aged(self, c: CandidateShard, w: _WorkerState) -> None:
        """Start `c` on `w` by its age, before the fair share picks."""
        self._commit(c, w)
        self.pool_cands = [x for x in self.pool_cands if x is not c]

    def _go_on_holding(self, last: AgedHold, aged: list[CandidateShard]) -> CandidateShard | None:
        """The shard of the last plan's hold `last`, when this plan still holds for it. It is started as
        soon as it may start: the room was freed for it, and shards before it in the fair share
        would take it. The hold also ends (`PlanResult.aged_hold_end`) when its shard no longer is
        an aged candidate that may hold (it left the queue, no host may run it), lost the host its
        room was held on (`_Placement._hold_lost_why`), waits for something other than room, its
        builds or its host's backpressure, or when one of a higher class has to hold. One that has
        waited there for `HOLD_HOST_S` starts on another host that could start it now."""
        c = next((c for c in aged if (c.job_id, c.shard_id) == (last.job_id, last.shard_id)), None)
        why: str | None
        if c is None or not self._may_hold(c):
            why = "gone"
        elif c.target != last.host:
            why = "host"
            self.res.aged_hold_moved = {"from": last.host, "to": c.target, "why": self.holder.lost_why or "unplaced"}
        elif any(PRIO_RANK[h.prio] < PRIO_RANK[c.prio] and self._may_hold(h) and self._aged_check(h)[1] in HOLD_WAITS
                 for h in aged):
            why = "class"
        else:
            w, why = self._aged_check(c)
            if w is None and (why in HOLD_WAITS
                              or why in [x.backpressure for x in self.worker_states if x.host == last.host]):
                w = self._start_elsewhere(c) if self.now - last.since >= HOLD_HOST_S else None
                if w is None:
                    return c
            if w is not None:
                if any(PRIO_RANK[h.prio] < PRIO_RANK[c.prio] and self._aged_check(h)[0] is w for h in self.pool_cands):
                    return c  # a hold is never against a higher class: that one goes first, `c` when room is left
                if w.host != last.host:
                    self._move_to(c, w)
                    self.res.aged_hold_moved = {"from": last.host, "to": w.host, "why": "waited"}
                self._start_aged(c, w)
                why = "started"
        self.res.aged_hold_end = why
        return None

    def _start_elsewhere(self, c: CandidateShard) -> _WorkerState | None:
        """The host where the holder `c` could start now, of those other than its own, None when none
        could: of several, the one where it would finish first."""
        key = (c.job_id, c.shard_id)
        noted = self.host_why.get(key)
        there = [w for w in self.holder.others if self._aged_check(replace(c, target=w.host, builds_in_s=0.0))[0] is w]
        if noted is None:
            self.host_why.pop(key, None)
        else:
            self.host_why[key] = noted  # its reasons are those of its own host
        return min(there, key=lambda w: c.est_on(w.name).expected_s, default=None)

    def _move_to(self, c: CandidateShard, w: _WorkerState) -> None:
        """Place `c` on `w`, where it starts now, instead of where this plan had placed it."""
        key = (c.job_id, c.shard_id)
        c.target, c.builds_in_s = w.host, 0.0
        c.placed = self.res.placed[key] = {
            **{k: v for k, v in (c.placed or {}).items() if k != "ready_s"},
            "host": w.host, "start_s": 0.0, "run_s": _secs(c.est_on(w.name).expected_s)}
        self.res.blocked_reasons.pop(key, None)

    def _aged_hold(self) -> tuple[CandidateShard | None, float]:
        """Stage 2 (below): go on with the last plan's hold, start the oldest aged shard, or hold for
        one; the shard held and its shadow time (None, 0.0: none)."""
        last = self.holder.last
        # Stage 2: Starvation aging + priority-scoped aged hold & EASY backfill shadow time.
        # High priority may establish a hold after `aging_s`; medium after `2 * aging_s` (and
        # only blocking medium/low, never high); low never holds. A shard whose builds are not on
        # its host yet (`builds_in_s`) holds as well, also once its cores are free, else those behind
        # it take them until the outputs are there; of one age, the build it waits for goes first.
        aged = sorted(
            [c for c in self.pool_cands if (self.now - c.ready_at) >= self.cfg.aging_s],
            key=lambda c: (PRIO_RANK[c.prio], c.ready_at, not c.spec.get("instance_of")),
        )
        # A hold lasts until its shard starts. Chosen anew in each plan it went to an older shard
        # whenever one was short of room, and ended in the plan that found the room: others took it.
        held = None if last is None else self._go_on_holding(last, aged)
        shadow_time = 0.0 if held is None else max(self._shadow_time_multi(held), held.builds_in_s)
        holds = () if held is None else ((held, shadow_time),)
        if self.res.starts:  # the last plan's hold: it started by its age, and no other does now
            aged = [c for c in aged if c is not self.res.starts[0]]
        elif self.accounts.aged_dispatches % max(1, self.cfg.aging_every) == 0 or len(self.running) == 0:
            # One that waits for its builds and holds nothing does not stand before the oldest that may start.
            oldest = next((c for c in aged if c.builds_in_s <= 0.0 or c is held
                           or (self._may_hold(c) and self._aged_check(c)[1] in HOLD_WAITS)), None)
            w = None if oldest is None or oldest is held else self._aged_check(oldest, holds)[0]
            if oldest is not None and w is not None:
                self._start_aged(oldest, w)
                aged = [c for c in aged if c is not oldest]
        if held is None:
            # The highest-priority aged shard that may hold and is actually blocked on cpu/mem/writes
            # or its builds (a pool-blocked shard must not mask others).
            held = next((c for c in aged if self._may_hold(c) and self._aged_check(c)[1] in HOLD_WAITS), None)
            if held is None:
                return None, 0.0
            shadow_time = max(self._shadow_time_multi(held), held.builds_in_s)
        self.res.aged_hold_for = (held.job_id, held.shard_id)
        self.res.shadow_s = round(shadow_time, 1)
        if last is None or self.res.aged_hold_end is not None:
            assert held.target is not None  # placement gave every candidate its host
            last = AgedHold(held.job_id, held.shard_id, held.target, promised_at=self.now + shadow_time,
                            since=self.now)
        self.res.aged_hold = last
        return held, shadow_time

    def _pin_waits(self, held: CandidateShard | None, shadow_time: float, told: Collection[str]) -> None:
        """`PlanResult.pin_waits`, but for the jobs `told`: one room check per job and host."""
        waiting: dict[str, list[CandidateShard]] = {}
        for c in self.ready_cands:
            if c.pin is not None and c.job_id not in told \
                    and self.res.blocked_reasons.get((c.job_id, c.shard_id)) in PIN_WAITS:
                waiting.setdefault(c.job_id, []).append(c)
        for job_id, cands in waiting.items():
            first = min(cands, key=lambda c: (c.ready_at, c.shard_id))
            rooms = [w.name for w in self.worker_states
                     if w.host != first.pin and self._room_without_pin(w, first, held, shadow_time)]
            self.res.pin_waits[job_id] = ([c.shard_id for c in cands], rooms)

    def _room_without_pin(self, w: _WorkerState, c: CandidateShard, held: CandidateShard | None,
                          shadow_time: float) -> bool:
        """Whether `w` could start `c` now if its job had no pin: its machine rules, drain,
        backpressure, load and aged hold."""
        if w.ineligible_reason(c, None, pins=False) is not None or _backpressure_holds(w.backpressure, c):
            return False
        if w.draining and self.drain_lead is not None and PRIO_RANK[c.prio] >= PRIO_RANK[self.drain_lead.prio]:
            return False
        if self._admission_check_room(w, c) is not None:
            return False
        return not (
            held is not None and PRIO_RANK[c.prio] >= PRIO_RANK[held.prio] and self._usable(w, held)
            and c.est_on(w.name).expected_s > shadow_time
            and not _fits_beside(c, held, cpu_avail=w.cpu_avail, avail_room_gib=w.avail_room_gib, load=w.load,
                                 running_pools=self.running_pools, worker_running_count=w.running_count,
                                 worker_exclusive=w.exclusive_running, cfg=self.cfg, worker=w.name))

    def _fair_share(self, held: CandidateShard | None, shadow_time: float) -> None:
        """Stages 3 and 4 (below), under the hold `_aged_hold` set (`held`, `shadow_time`)."""
        # Stage 3 & 4: Fair-share picking + priority-scoped EASY backfill + start pacing + wait attribution
        # A start takes room (cores, memory, pools, pace, write sets, build keys), so a shard refused
        # stays refused, and is not checked again after each start: only once more at the end, for the
        # reason the last start left it with. A start after which a host's memory may admit more than
        # before (`_MemLoad.may_admit_more_than`) breaks that assumption: then the shards refused
        # before are ranked and checked again at once. So a tick makes O(waiting) checks, and as many
        # again per such start. The search of a host's work ahead (`_memory_s`) makes the same
        # assumption; tests/test_shard_placement.py holds it against a linear walk, and
        # tests/test_fair_share_order.py this loop against one that checks all after every start.
        # That one starts the same shards; it may name another of a shard's reasons when pacing ends
        # the tick, as it saw the reasons between.
        waiting = [c for c in self.pool_cands if c.builds_in_s <= 0.0]  # the others start nowhere yet
        # While the held shard waits for its builds, their rows are the hold (`_first_admitted`).
        rows = {(c.job_id, c.shard_id): self._shadow_time_multi(c) for c in waiting
                if held is not None and c.job_id == held.job_id and c.shard_id in self.holder.builds}
        hold = _Hold(held, shadow_time, rows)
        refused: list[CandidateShard] = []  # those checked before the last start
        while True:
            got = self._first_admitted(waiting, hold)
            if got is not None:
                i, w = got
                before = w.load
                self._commit(waiting[i], w)
                refused += waiting[:i]
                waiting = waiting[i + 1:]
                if w.load.may_admit_more_than(before):
                    waiting, refused = refused + waiting, []
            elif refused:
                waiting, refused = refused + waiting, []
            else:
                break
        if hold.waiting_rows:
            self.res.shadow_s = round(min(shadow_s for _, shadow_s in hold.waiting_rows.values()), 1)
        # The last pass admitted none, so it checked every shard still waiting.
        self.res.mem_waits = [[c.job_id, c.shard_id, c.key_family, round(load_on(c, c.target, self.cfg).committed_gib, 2),
                               c.target] for c in self.mem_refused]

    def _first_admitted(self, waiting: list[CandidateShard], hold: _Hold) -> tuple[int, _WorkerState] | None:
        """Rank `waiting` in place by `_fair_order` (`high` first, then lower usage/weight ratio, then
        priority, then ready_at), the rows of the builds the held shard waits for before all others
        of its class or a lower one (a hold is never against a higher class), and the index of the first that may start now with its worker; None when none may. Records
        why each one before it may not, and in `mem_refused` the first that wait for memory."""
        self.mem_refused = []
        fair: dict[tuple[str, str, str], Any] = {}  # a member's key is the same for all its shards of a class

        # A plan without such rows ranks all alike: no class is above this one.
        rows_class = PRIO_RANK[hold.held.prio] if hold.held is not None and hold.rows else 0

        def order(c: CandidateShard) -> tuple[Any, ...]:
            rank = 0 if (c.job_id, c.shard_id) in hold.rows else -1 if PRIO_RANK[c.prio] < rows_class else 1
            member = (c.team, c.prio, c.who)
            if member not in fair:
                fair[member] = self._fair_order(c)[0]
            return (rank, fair[member], PRIO_RANK[c.prio], c.ready_at)

        waiting.sort(key=order)
        holds = hold.holds()
        for i, c in enumerate(waiting):
            key = (c.job_id, c.shard_id)
            is_row = key in hold.rows  # the hold is not against its own rows
            if _at_job_cap(self.running_jobs, self.cfg) and c.job_id not in self.running_jobs:
                self.res.blocked_reasons[key] = "jobcap"
                self.host_why.pop(key, None)
                continue
            # A write conflict with an aged hold blocks same-or-lower priority in that landing tree.
            if c.writes and not is_row and key != self.res.aged_hold_for and any(
                PRIO_RANK[c.prio] >= PRIO_RANK[held.prio]
                and held.writes
                and _write_sets_conflict(c.write_scope(), c.writes_on(c.target), held.write_scope(), held.writes_on(held.target))
                for held, _ in holds
            ):
                self.res.blocked_reasons[key] = "aged-hold-writes"
                self.host_why.pop(key, None)
                continue
            chosen, why = self._pick_worker(c, holds=() if is_row else holds)
            if is_row:
                hold.row_checked(c, why)
                holds = hold.holds()
            if chosen is not None:
                self.res.blocked_reasons.pop(key, None)
                return i, chosen
            if why == "pace":
                why = self.res.blocked_reasons.setdefault(key, "pace")
            else:
                why = self.res.blocked_reasons[key] = why or "no-worker"
            if why == "mem" and len(self.mem_refused) < MEM_WAITS_MAX:
                self.mem_refused.append(c)
        return None


@dataclass
class _OutputsInUse:
    """Beside the write sets held, the outputs fetched to a host (`fetched_before`) as picking keeps
    them, by landing tree: what the shards running read of them, and the writes of the builds their
    readers wait for, those that run and those that may start (`_Plan._note_first_builds`)."""

    read: list[tuple[WriteScope, list[str]]] = field(default_factory=list)
    written: list[tuple[WriteScope, list[str]]] = field(default_factory=list)
    upstream_read: list[tuple[WriteScope, list[str]]] = field(default_factory=list)
    fetched_written: list[tuple[WriteScope, list[str]]] = field(default_factory=list)
    upstream_of: dict[tuple[str, str], list[str]] = field(default_factory=dict)
    fetch_active: bool = False


@dataclass
class _Hold:
    """The aged hold (`_Plan._aged_hold`) as picking keeps it: for `held`, whose room is needed in
    `shadow_s`; or, while it waits for builds, for their rows on its host. Those are ranked before
    every other shard of its class or a lower one, and what they need there is kept (their cores, memory, pools and writes),
    not what `held` will: else the row starts only when its room is still free at its turn, and
    older shards of another job take each core as it frees."""

    held: CandidateShard | None
    shadow_s: float
    # The rows that may start (their own builds are there), by shard key, each with its shadow time.
    rows: dict[tuple[str, str], float]
    # Of them, those checked and refused for room: they hold. One refused for another reason (a
    # pool, the same build in another job) would not use the room, and one that started has its own.
    waiting_rows: dict[tuple[str, str], tuple[CandidateShard, float]] = field(default_factory=dict)

    def row_checked(self, row: CandidateShard, why: str | None) -> None:
        """`why` the row may not start, None when it starts now."""
        key = (row.job_id, row.shard_id)
        if why in ROOM_WAITS:
            self.waiting_rows[key] = (row, self.rows[key])
        else:
            self.waiting_rows.pop(key, None)

    def holds(self) -> Collection[tuple[CandidateShard, float]]:
        """The shards room is held for now, each with its shadow time."""
        if self.waiting_rows:
            return self.waiting_rows.values()
        return () if self.held is None else ((self.held, self.shadow_s),)


class _BuildsOn(NamedTuple):
    """What a plan finds of the builds a shard needs on one host, which it does not change while it
    places: the same for every shard of the job that needs the same builds (`_Placement._builds_on`)."""

    there: bool  # each is `done` there
    pending: bool  # one is asked for there
    started: bool  # one runs or is done there, not as another job's build of the same key
    # Each build after those before it: its id, its candidate, its state there (`build_outputs`), its own builds.
    steps: tuple[tuple[str, CandidateShard, tuple[str, float | None] | None, frozenset[str]], ...]


@dataclass
class _Placement:
    """The placement pass of one plan (`run`, below), with what it keeps while it places."""

    asks_failed: ClassVar[bool] = False  # whether this process has said that `note_asks` left notes out

    # Placement (docs/scheduling.md, "Placement"): each tick, in stage 3's order (`_order`), every ready
    # shard that may start (it passed stage 1) and is not bound chooses the host where it would finish first,
    # and may start this tick only there, by the admission rules. On host h it would start at
    #   start = max(cores_wait(h), ready(h), floor(h), memory(h)),
    #   cores_wait(h) = 0 when its cores are free on h beside what runs and was placed ahead of it
    #                   there (never for an exclusive shard while anything runs or is placed there),
    #                   else the earliest predicted end of running and placed-ahead shards on h at
    #                   which its cores are free (all ends for an exclusive shard, fallback drain(h)),
    # the work ahead being h's running shards for their predicted remaining time, the not-started
    # work of the jobs bound to h, and the shards placed on h earlier in this pass (all jobs, in
    # this order); ready(h) is the time until the build outputs it needs are on h (`_ready_s`), and
    # memory(h) is the first predicted end at which admission's memory check admits it (`_memory_s`).
    # It finishes at start + its predicted duration there; once a job's build chain has started
    # (`running` or `done`, excluding shared-key rows) on an eligible host that can still finish
    # it, a shard needing that chain chooses among `built + started` hosts, and a host with none of
    # it joins them when, charged (below), it would still finish the shard sooner than each of them.
    # The least finish wins; an exact tie goes first to a host with a
    # `pending` build of the chain, then to the host with more remaining free cores (cpu_avail
    # less cores placed earlier in this pass).
    # To the finish the comparison adds `JOIN_GAIN_S` on a host where a build the shard needs is still
    # to be asked for: one h neither has nor runs nor was asked for (`_ready_s`). Its start waits for
    # the builds already, so their time is not charged again: a build made twice costs less than a
    # host that stands idle. Once they are asked for the charge is gone: the placement stands until
    # another host is ahead by as much.
    # Nothing else is kept: an unstarted shard is placed again, next tick or in its turn (`run`), a
    # started one never moves.
    # But the shard room is held for (`_Plan._aged_hold`) stays on the host it is held on, whatever the
    # comparison says, until it loses that host (`_hold_lost_why`): on another one it would wait anew,
    # and the room freed for it would go to others.
    # Admission's own facts bound the start from below: a shard waits until no running shard writes
    # what it writes in the same landing tree (`_writes_wait`); a host under backpressure (CPU
    # throttling, memory reclaim, swapping, preemption) admits nothing before the first predicted end of its
    # running shards, never while nothing of the queue runs there (the pressure comes from
    # outside); one running an exclusive shard, nothing before its running shards have ended; one
    # draining for an exclusive shard ahead of it, nothing before that shard has run there too. A
    # host that would not admit it even when empty is never chosen.
    #
    # The tail: a shard that only one host may run has no host to choose, and once `TAIL_S` of work
    # not started is placed there, when it starts there decides nothing this tick. It is placed there
    # without its start being simulated (`tails`): its predicted start is then a lower bound
    # (`_least_s`), marked `least`. Whatever needs that host's work ahead exactly simulates its tail
    # first, in order (`_simulate`), and only as far as it needs: so nothing else a plan decides differs.
    #
    # Not every shard is placed anew: of a long backlog a plan starts a few, and the others would go
    # where they were. Those it leaves (`_leave`, decided by `run`) wait on their last host, where
    # picking checks them as any other. Their work there counts as work ahead, but is not
    # simulated: it delays by its core-seconds over the host's cores (`kept_s`, `_behind_s`) what
    # comes after them and has to wait for room there.
    plan: _Plan
    # For the log only: the host each waiting shard was last placed on (`plan(planned=...)`).
    planned: Mapping[tuple[str, str], str] = field(default_factory=dict)
    # Where the last plan had each waiting shard wait (`plan(last_placed=...)`).
    last_placed: Mapping[tuple[str, str], LastPlacement] = field(default_factory=dict)
    # Where the jobs' build outputs are (`build_outputs`).
    host_builds: Callable[[str, str, str], tuple[str, float | None] | None] = field(init=False)
    # Each job's `build_hosts` rows by `(job_id, build_id, host)`, once per plan.
    build_rows: dict[tuple[str, str, str], dict[str, Any]] = field(init=False)
    # Online workers by host name, once per plan.
    workers_by_host: dict[str, _WorkerState] = field(init=False)
    # Per host: the core-seconds ahead (above).
    ahead: dict[str, float] = field(default_factory=dict)
    # Per host: the cores of the shards placed on it earlier in this pass, not started (`_cores_wait_s`).
    placed_cores: dict[str, float] = field(default_factory=dict)
    # Per host: sorted `(end_s, cores)` of running shards and earlier placements (`_cores_wait_s`).
    core_ends: dict[str, list[tuple[float, float]]] = field(default_factory=dict)
    # Per host: the cores free now and after each of `core_ends`, until the next placement there (`_free_cores`).
    free_cores: dict[str, list[float]] = field(default_factory=dict)
    # Per host: when each pack asked of it would finish, until the next placement there (`_pack_s`).
    pack_ends: dict[str, dict[tuple[str, str], float | None]] = field(default_factory=dict)
    # Per host: the first and the last predicted end of its running shards (`_running_ends`).
    running_ends: dict[str, tuple[float, float]] = field(default_factory=dict)
    # Per host: the memory over the ends of its running shards and the earlier placements (`_memory_walk`).
    memory_walks: dict[str, _MemWalk] = field(default_factory=dict)
    # Per host: the core-seconds of the shards placed on it earlier in this pass, not started (`_is_tail`).
    placed_work: dict[str, float] = field(default_factory=dict)
    # Per host: the memory of what runs there and was placed there earlier in this pass (`_has_room`).
    placed_load: dict[str, _MemLoad] = field(default_factory=dict)
    # Per host: the seconds of the whole host that the shards left there take, of those before the
    # current one in the order; and when the current one would start there without them (`_behind_s`).
    kept_s: dict[str, float] = field(default_factory=dict)
    simulated_s: dict[str, float] = field(default_factory=dict)
    # Per host: its tail, the shards placed there but not simulated yet, in order, each with its `ready_s` (`_simulate`).
    tails: dict[str, collections.deque[tuple[CandidateShard, float]]] = field(default_factory=dict)
    # The placement of each candidate placed.
    targets: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    # Each shard as a candidate for its estimates: the plan's candidates, and others as asked (`_shard_cand`).
    shard_cands: dict[tuple[str, str], CandidateShard] = field(init=False)
    # The builds requested in this pass, and the packs asked, by when done.
    in_flight: dict[tuple[str, str, str], float] = field(default_factory=dict)
    packs_in_flight: dict[tuple[str, str, str], float] = field(default_factory=dict)
    # Memos: `_builds_before`, each job's `_facts`, and what the plan does not change of the builds on
    # a host: `_builds_on` by (job, builds, host), and by (job, build, host) where a fetch would come
    # from (`_source`) and its estimate (`_fetch_s`).
    before_memo: dict[tuple[str, str], frozenset[str]] = field(default_factory=dict)
    job_facts: dict[str, tuple[dict[str, dict[str, Any]], frozenset[str], dict[str, frozenset[str]]]] = field(default_factory=dict)
    builds_on: dict[tuple[str, frozenset[str], str], _BuildsOn] = field(default_factory=dict)
    sources: dict[tuple[str, str, str], tuple[str, float | None] | None] = field(default_factory=dict)
    fetch_ests: dict[tuple[str, str, str], float | None] = field(default_factory=dict)
    # The builds missing for each shard placed where they are not (`_ready_s`).
    missing: dict[tuple[str, str], dict[str, tuple[float, str | None]]] = field(default_factory=dict)
    # Each shard placed where its builds are not: when they are there, when it would start, and
    # what that start waits for (`_note_wait`).
    start_waits: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    # For the log only: the times of its parts (`plan(fn_ms=...)`).
    fn_ms: dict[str, list[float]] | None = None

    def __post_init__(self) -> None:
        plan = self.plan
        self.host_builds = build_outputs(plan.jobs, plan.running, plan.now)
        self.build_rows = {(j["id"], r["build_id"], r["host"]): r for j in plan.jobs for r in j.get("build_hosts") or []}
        self.workers_by_host = {w.host: w for w in plan.worker_states}
        self.shard_cands = {(c.job_id, c.shard_id): c for c in plan.candidates}

    def _facts(self, job_id: str) -> tuple[dict[str, dict[str, Any]], frozenset[str], dict[str, frozenset[str]]]:
        """The job's shard specs by id, its build shards but those that ended without outputs
        (`builds_without_outputs`), and the builds before each shard of its manifest
        (`builds_upstream`), once per plan."""
        got = self.job_facts.get(job_id)
        if got is None:
            job = self.plan.jobs_by_id[job_id]
            specs = shard_specs(job)
            builds = frozenset(sid for sid, s in specs.items() if s.get("kind") == "build")
            got = self.job_facts[job_id] = (specs, builds - builds_without_outputs(job), builds_upstream(job["manifest"]))
        return got

    def _shard_cand(self, job_id: str, sid: str, spec: dict[str, Any] | None = None) -> CandidateShard:
        """Shard `sid` of the job (of spec `spec`, by default its own) as a candidate, for its
        estimates: a ready shard's own, any other made once, so that each asks its estimate on a
        host once."""
        got = self.shard_cands.get((job_id, sid))
        if got is None:
            job = self.plan.jobs_by_id[job_id]
            specs = self._facts(job_id)[0]
            spec = planning_spec(specs[sid] if spec is None else spec, str(job["manifest"].get("workspace") or ""))
            reached = self.plan.reached.of(job_id, sid, spec)
            got = self.shard_cands[(job_id, sid)] = CandidateShard(
                job_id=job_id, shard_id=sid, who=job["who"], team=job.get("team", "default"),
                prio=effective_prio(job), spec=spec, ready_at=0.0, bound_gib=0.0, need_cores=0.0,
                expected_s=0.0,
                est=default_plan_estimate(self.plan.history, spec).at_least(reached) if self.plan.estimate is None else None,
                target=instance_host(sid) if spec.get("instance_of") else None,
                has_commit=isinstance(job["manifest"].get("source"), dict),
                requires=frozenset(spec.get("requires") or ()),
                pin=self.plan._pin(job), tree_unusable=frozenset(job.get("tree_unusable") or ()),
                checkout_key=self.plan._keys(job).scope(spec),
                writes=[*execution_writes(job, spec), *collided_writes(job, spec)])
            got.estimator = self.plan._estimator(got)
        return got

    def _memory_walk(self, w: _WorkerState) -> _MemWalk:
        """The memory of `w` over the work ahead on it: what runs there, extended by each placement
        on it earlier in this pass (`_record_end`)."""
        got = self.memory_walks.get(w.host)
        if got is None:
            got = self.memory_walks[w.host] = _timed(
                self.fn_ms, "memory_walk", _MemWalk,
                w.avail_room_gib,
                (_WorkEnd(r.remaining_s(self.plan.now), running_mem_item(r, self.plan.now, self.plan.cfg), r.mapped_part, r.mem_gib, r.key_family) for r in w.running),
                self.plan.cfg.mem_pending_factor)
        return got

    def _start_s(self, w: _WorkerState, c: CandidateShard, ready_s: float) -> float:
        """When `c`, whose builds are on `w` in `ready_s`, would start there (above)."""
        others_s = max(self._cores_wait_s(w, c), ready_s, self._floor_s(w, c))
        return max(others_s, _timed(self.fn_ms, "memory_search", _memory_s, w, c, walk=self._memory_walk(w),
                                    cfg=self.plan.cfg, others_s=others_s, oversize=self.plan._oversize))

    def _is_tail(self, w: _WorkerState) -> bool:
        """Whether a shard placed on `w` now, which no other host may run, joins its tail (above)."""
        return self.placed_work.get(w.host, 0.0) > TAIL_S * w.cpu_budget

    def _least_s(self, w: _WorkerState, c: CandidateShard, ready_s: float) -> float:
        """A lower bound of `_start_s` while `w` has a tail: its waits but the one for memory, by the
        work simulated there. What the tail adds only takes cores until it ends."""
        return max(self._cores_wait_s(w, c), ready_s, self._floor_s(w, c))

    def _place_on(self, w: _WorkerState, c: CandidateShard, start_s: float, run_s: float) -> None:
        """Count `c`, placed on `w`, for the candidates placed after it."""
        self._add_ahead(w, c)
        self._record_end(w, c, start_s, run_s)

    def _simulate(self, w: _WorkerState, most: int | None = None) -> None:
        """Simulate the tail of `w`, in the order it was placed: all of it, or its first `most`."""
        tail = self.tails.get(w.host)
        while tail and (most is None or most > 0):
            _timed(self.fn_ms, "tail", self._simulate_one, w, *tail.popleft())
            most = None if most is None else most - 1

    def _simulate_one(self, w: _WorkerState, c: CandidateShard, ready_s: float) -> None:
        """Simulate `c`, the first of the tail of `w`."""
        start_s = self._start_s(w, c, ready_s)
        self._place_on(w, c, start_s, self._run_s(w, c, start_s))

    def _run_s(self, w: _WorkerState, c: CandidateShard, start_s: float) -> float:
        """The predicted duration of `c` on `w`, infinite where its memory never lets it start. A
        predicted start says that admission took its memory at some end (`_memory_s`): only one
        without is looked at further, so a backlog that fits everywhere pays nothing for the rule."""
        if start_s == math.inf and not self.plan._admits_when_empty(c, w):
            return math.inf
        return c.est_on(w.name).expected_s

    def _core_ends(self, w: _WorkerState) -> list[tuple[float, float]]:
        """Sorted `(end_s, cores)` of shards running on `w` and those placed ahead of the current
        candidate in this pass (`_record_end`)."""
        got = self.core_ends.get(w.host)
        if got is None:
            got = self.core_ends[w.host] = sorted(
                (r.remaining_s(self.plan.now), r.counted_cores) for r in w.running
            )
        return got

    def _record_end(self, w: _WorkerState, c: CandidateShard, start_s: float, run_s: float) -> None:
        """Record one chosen placement once, for the candidates placed after it."""
        end_s = start_s + run_s
        if not math.isinf(end_s):
            _timed(self.fn_ms, "memory_walk", self._memory_walk(w).add,
                   _WorkEnd(end_s, c.item_on(w.name), candidate_mapped(c, worker=w.name), family=c.key_family))
            bisect.insort(self._core_ends(w), (end_s, c.est_on(w.name).cores))
            self._host_changed(w)

    def _host_changed(self, w: _WorkerState) -> None:
        """Forget what was kept of `w` as it was before a placement there."""
        self.free_cores.pop(w.host, None)
        self.pack_ends.pop(w.host, None)

    def _free_cores(self, w: _WorkerState) -> list[float]:
        """The cores free on `w` now, beside what runs and was placed there, and after each of its
        `_core_ends`. Every candidate asks each host for them and a placement changes one host's, so
        they are summed again only after one there. They are always summed whole, in the order of the
        ends: sums kept over parts of the list would add the cores in another order, and rounding
        would then decide the shards that need exactly what is free."""
        got = self.free_cores.get(w.host)
        if got is None:
            got = self.free_cores[w.host] = _timed(self.fn_ms, "core_sums", list, itertools.accumulate(
                map(operator.itemgetter(1), self._core_ends(w)),
                initial=w.cpu_avail_raw - self.placed_cores.get(w.host, 0.0)))
        return got

    def _running_ends(self, w: _WorkerState) -> tuple[float, float]:
        """The first (infinity: none) and the last (0: none) predicted end of the shards running on `w`."""
        got = self.running_ends.get(w.host)
        if got is None:
            ends = [r.remaining_s(self.plan.now) for r in w.running]
            got = self.running_ends[w.host] = (min(ends, default=math.inf), max(ends, default=0.0))
        return got

    def _ahead(self, w: _WorkerState) -> float:
        got = self.ahead.get(w.host)
        if got is None:
            got = sum(r.counted_cores * r.remaining_s(self.plan.now) for r in w.running)
            self.ahead[w.host] = got
        return got

    def _drain_s(self, w: _WorkerState) -> float:
        """The work ahead on `w` over its cores (`_ahead`)."""
        return self._ahead(w) / w.cpu_budget

    def _add_ahead(self, w: _WorkerState, c: CandidateShard) -> None:
        """Count `c`, placed on `w`, as work ahead of the candidates placed after it."""
        e = c.est_on(w.name)
        self.ahead[w.host] = self._ahead(w) + e.cores * e.expected_s
        self.placed_work[w.host] = self.placed_work.get(w.host, 0.0) + e.cores * e.expected_s
        self.placed_cores[w.host] = self.placed_cores.get(w.host, 0.0) + e.cores
        self.placed_load[w.host] = self.placed_load.get(w.host, w.load).plus(load_on(c, w.name, self.plan.cfg))
        self._host_changed(w)

    def _has_room(self, hosts: Iterable[_WorkerState]) -> bool:
        """Whether one of `hosts` has cores and memory left for a further start this tick, beside what
        runs there and was placed there: without them admission takes no shard (`_check_admission`)."""
        return any(w.backpressure is None and w.exclusive_running == 0
                   and w.cpu_avail > self.placed_cores.get(w.host, 0.0)
                   and w.avail_room_gib > self.placed_load.get(w.host, w.load).committed_gib for w in hosts)

    def _leave(self, c: CandidateShard) -> bool:
        """Leave `c` where the last plan had it wait, with its estimates and its reason there; False
        when it has to be placed anew: that host may not run it any more, or a build it needs failed
        there or is there no longer."""
        key = (c.job_id, c.shard_id)
        last = self.last_placed[key]
        w = self.workers_by_host.get(last.host)
        if w is None or w.waits_for_pressure(c) or w.ineligible_reason(c, None) is not None:
            return False
        on = self._builds_on(c.job_id, self._builds_before(c.job_id, c.shard_id), w.host)
        if not on.there:
            if last.builds_at is None or any(
                state is not None and state[0] == "failed"
                or (
                    (state is None or (state[0] == "pending" and not fetch_source(
                        (self.build_rows.get((c.job_id, b, w.host)) or {}).get("via"))))
                    and w.ineligible_reason(o, w.host) is not None
                )
                for b, o, state, _ in on.steps
            ):
                return False
            c.builds_in_s = max(NOT_THERE_S, last.builds_at - self.plan.now)
            self.start_waits[key] = {"start_why": last.why or "host-build"}
        c._on, c.target = last.ests, w.host
        c.placed = self.targets[key] = {**last.placed, "left": last.plans + 1}
        self.plan.res.left[key] = c
        e = c.est_on(w.name)
        work = e.cores * e.expected_s
        self.ahead[w.host] = self._ahead(w) + work
        self.placed_work[w.host] = self.placed_work.get(w.host, 0.0) + work
        self.kept_s[w.host] = self.kept_s.get(w.host, 0.0) + work / w.cpu_budget
        return True

    def _behind_s(self, w: _WorkerState, c: CandidateShard, start_s: float, ready_s: float) -> float:
        """The start of `c` on `w`, by the work simulated there `start_s`, behind the shards left there
        before it as well (`kept_s`): they delay it when it has to wait there for cores or memory,
        not when it could start now, as none of them does."""
        self.simulated_s[w.host] = start_s
        kept_s = self.kept_s.get(w.host, 0.0)
        if kept_s <= 0.0:
            return start_s
        room_s = start_s if start_s > max(ready_s, self._floor_s(w, c)) else self._cores_wait_s(w, c)
        return start_s if room_s <= 0.0 else max(start_s, room_s + kept_s)

    def _to_place(self, order: list[CandidateShard]) -> set[tuple[str, str]]:
        """The shards of `order` this plan places anew whatever their class has had: the bound rows
        (the builds asked for among them), the shard room is held for, those the last plan did not have
        (new, or in a new attempt); and of the others the ones left longest, so many that each is placed
        anew in one of `PLACED_WITHIN` plans in a row. The exclusive shard a host drains for needs no
        rule: it is the first of its class (`_order`)."""
        holder = self.plan.holder.last
        always: set[tuple[str, str]] = set() if holder is None else {(holder.job_id, holder.shard_id)}
        others: list[tuple[int, tuple[str, str]]] = []
        for c in order:
            key = (c.job_id, c.shard_id)
            last = self.last_placed.get(key)
            if c.target is not None or last is None or last.ready_at != c.ready_at:
                always.add(key)
            elif key not in always:
                others.append((last.plans, key))
        longest = heapq.nlargest(math.ceil(len(others) / PLACED_WITHIN), others, key=operator.itemgetter(0))
        return always | {key for _, key in longest} | {key for plans, key in others if plans >= PLACED_WITHIN - 1}

    def _cores_wait_s(self, w: _WorkerState, c: CandidateShard) -> float:
        """The wait for `c`'s cores on `w`: 0 when its cores are free now beside what runs there
        and the shards placed ahead of it in this pass; otherwise the earliest predicted end of
        running and placed-ahead shards at which `c`'s cores are free (all ends for an exclusive
        shard while anything runs or was placed ahead of it there; fallback `_drain_s`)."""
        placed = self.placed_cores.get(w.host, 0.0)
        if (w.running_count > 0 or placed > 0.0) and (c.spec.get("pools") or {}).get("exclusive", 0) > 0:
            events = self._core_ends(w)
            return max(0.0, events[-1][0]) if events else self._drain_s(w)
        need = c.est_on(w.name).cores
        if need <= w.cpu_avail - placed or c.spec.get("apply"):  # an apply waits for no cores (`APPLY_CORES`)
            return 0.0
        events = self._core_ends(w)
        if not events:
            return self._drain_s(w)
        free = self._free_cores(w)
        i = bisect.bisect_left(free, need, 1)
        return max(0.0, events[i - 1][0]) if i < len(free) else max(events[-1][0], self._drain_s(w))

    def _floor_s(self, w: _WorkerState, c: CandidateShard) -> float:
        """The earliest start admission allows `c` on `w` (above)."""
        not_before = self.plan._writes_wait(c, w.host)
        first_s, last_s = self._running_ends(w)
        if _backpressure_holds(w.backpressure, c):
            not_before = max(not_before, first_s)
        if w.exclusive_running > 0:
            return max(not_before, last_s)
        if not self.plan._usable(w, c):  # draining for an exclusive shard ahead of `c`
            assert self.plan.drain_lead is not None
            return max(not_before, last_s + self.plan.drain_lead.est_on(w.name).expected_s)
        return not_before

    def _builds_before(self, job_id: str, sid: str) -> frozenset[str]:
        """The builds shard `sid` comes after, directly or through other shards of any kind: the
        outputs it needs (a task after a task after a build needs that build's outputs too), so
        none of the builds that ended without any (`builds_without_outputs`)."""
        got = self.before_memo.get((job_id, sid))
        if got is None:
            specs, builds, upstream = self._facts(job_id)
            if sid in upstream:
                got = upstream[sid] if upstream[sid] <= builds else upstream[sid] & builds
            else:  # a row the plan's shards added (an instance, a pack, a fetch)
                before = [d for d in specs[sid].get("after") or [] if d in specs]
                got = frozenset().union(*(self._builds_before(job_id, d) | (builds & {d}) for d in before))
            self.before_memo[(job_id, sid)] = got
        return got

    def _builds_on(self, job_id: str, need: frozenset[str], host: str) -> _BuildsOn:
        """The builds `need` of the job on `host`, as this plan found them. A backlog holds thousands of
        shards that need one of a few sets of builds: each set is looked up on a host once per plan."""
        got = self.builds_on.get((job_id, need, host))
        if got is None:
            order = sorted(need, key=lambda b: (len(self._builds_before(job_id, b)), b))
            steps = tuple((b, self._shard_cand(job_id, b), self.host_builds(job_id, b, host), self._builds_before(job_id, b))
                          for b in order)
            states = [(b, None if state is None else state[0]) for b, _, state, _ in steps]
            got = self.builds_on[(job_id, need, host)] = _BuildsOn(
                there=all(st == "done" for _, st in states), pending=any(st == "pending" for _, st in states),
                started=any(st in ("running", "done") and (self.build_rows.get((job_id, b, host)) or {}).get("via") != "key"
                            for b, st in states),
                steps=steps)
        return got

    def pressure_waits(self) -> None:
        """Defer pressure waits before exclusive and class drains or aged holds.

        Leave physical eligibility intact for oversize and too-large decisions. A missing
        build that waits for pressure is temporary, never a failed host build.
        """
        if not any(w.pressure_reserve_gib for w in self.plan.worker_states):
            return
        kept, deferred = [], []
        for c in self.plan.candidates:
            hosts = self.plan._hosts_of(c)
            for w in hosts:
                if w.pressure_blocks(c, self.plan.cfg):
                    w.pressure_waits.add((c.job_id, c.shard_id))
                elif self._builds_before(c.job_id, c.shard_id):
                    # Use the same routes as placement. A fetch can fit when a
                    # rebuild cannot, and an existing fetch cannot switch to a build.
                    self._ready_s(c, w, probe=True)
            if any(w.waits_for_pressure(c) for w in hosts) and not any(
                    not w.waits_for_pressure(c) and self.plan._admits_when_empty(c, w)
                    and math.isfinite(self._ready_s(c, w, probe=True)[0]) for w in hosts):
                deferred.append(c)
            else:
                kept.append(c)
        # A real prior excess still fails against physical room, even under pressure.
        for c in self.plan._drop_too_large(deferred):
            self.plan.res.blocked_reasons[(c.job_id, c.shard_id)] = "mem"
        self.plan.candidates = kept
        self.pack_ends.clear()  # Placement must time new packs after admission sets the drains.

    def _fetch_blocked(self, job_id: str, build: str, w: _WorkerState, src: str) -> bool:
        if w.pressure_reserve_gib:
            row = self._archive_cand(job_id, build, w.host, src)
            if row is not None and w.pressure_blocks(row, self.plan.cfg):
                return True
        source = self.workers_by_host.get(src)
        if source is None or not source.pressure_reserve_gib:
            return False
        # A pending fetch is bound to its original source, even if another
        # archive would now be faster. Only an unstarted pack needs admission.
        if (job_id, build, src) in self.packs_in_flight:
            return False
        selected = self._source(job_id, build, w.host)
        if selected is not None and selected[0] == src and selected[1] is not None:
            return False
        sid = pack_id(build, src)
        if any(s["shard_id"] == sid and s["state"] in ("running", "done")
               for s in self.plan.jobs_by_id[job_id]["shards"]):
            return False
        pack = self._archive_cand(job_id, build, src, src)
        return pack is not None and source.pressure_blocks(pack, self.plan.cfg)

    def _ready_s(self, c: CandidateShard, w: _WorkerState, *, probe: bool = False
                 ) -> tuple[float, dict[str, tuple[float, str | None]], float]:
        """When the outputs of the builds `c` needs (`_builds_before`) are on `w`, and each
        frontier build `w` lacks and is not building with its own finish time: 0 for those it has,
        the remaining time of one it runs, never for one that failed there, else its predicted
        duration there after the builds before it there (a second host builds them), or, sooner,
        after them and its archive's pack, its fetch there (`_fetch_s`). `done_at` covers the full
        missing chain, while `missing` keeps only frontier builds whose own prerequisite builds are
        already `done` on `w`; each maps to its finish and the host it is fetched from (None: built
        there). Last, the replay still to ask for: the summed durations there of the builds `w`
        neither has nor runs nor was asked for, in an earlier tick or in this pass.
        Where all are done nothing else is read. Where one is not, the answer holds for this shard
        only: it changes with the time, with what this pass asked for so far and with the work placed
        ahead of a pack on its host."""
        on = self._builds_on(c.job_id, self._builds_before(c.job_id, c.shard_id), w.host)
        if on.there:
            return 0.0, {}, 0.0
        if not probe:
            self.plan.res.ready_missing += 1
        done_at: dict[str, float] = {}
        done: set[str] = set()
        missing: dict[str, tuple[float, str | None]] = {}
        replay_s = 0.0
        for b, o, state, prereqs in on.steps:  # each after the builds before it
            got = None if state is None else state[0]
            if got == "done":
                done_at[b] = 0.0
                done.add(b)
            elif got == "running" and state is not None and state[1] is not None:
                done_at[b] = max(0.0, float(state[1]))
            elif got == "failed":
                done_at[b] = math.inf
            elif (c.job_id, b, w.host) in self.in_flight:
                done_at[b] = self.in_flight[(c.job_id, b, w.host)]
            else:  # not there: built after its own builds there (asked for already, or now)
                before = max((done_at[d] for d in prereqs), default=0.0)
                build_why = w.ineligible_reason(o, w.host)
                local_blocked = w.pressure_blocks(o, self.plan.cfg)
                may_build = not local_blocked and build_why is None and self._may_build(c, o, w)
                own_s = o.est_on(w.name).expected_s if may_build else math.inf
                done_at[b] = own_s + before
                src = None
                pending_src = fetch_source((self.build_rows.get((c.job_id, b, w.host)) or {}).get("via"))
                if got is None:
                    fetched = self._fetch_s(c.job_id, b, w.host)
                    source = self.sources.get((c.job_id, b, w.host))
                    if source is not None and self._fetch_blocked(c.job_id, b, w, source[0]):
                        if not may_build:
                            w.pressure_waits.add((c.job_id, c.shard_id))
                        fetched = None
                    if fetched is None and local_blocked:
                        w.pressure_waits.add((c.job_id, c.shard_id))
                    if fetched is not None and max(before, fetched[1]) + fetched[2] < done_at[b]:
                        src = fetched[0]
                        done_at[b] = max(before, fetched[1]) + fetched[2]
                        own_s = fetched[2]
                    if math.isfinite(own_s):
                        replay_s += own_s
                    if all(d in done for d in prereqs) and math.isfinite(done_at[b]):
                        missing[b] = (done_at[b], src)
                elif got == "pending" and pending_src:
                    if self._fetch_blocked(c.job_id, b, w, pending_src):
                        w.pressure_waits.add((c.job_id, c.shard_id))
                        done_at[b] = math.inf
                    else:
                        fetched = self._fetch_s(c.job_id, b, w.host)
                        if fetched is not None:
                            done_at[b] = max(before, fetched[1]) + fetched[2]
                        elif local_blocked:
                            w.pressure_waits.add((c.job_id, c.shard_id))
                elif local_blocked:
                    w.pressure_waits.add((c.job_id, c.shard_id))
        ready_s = max(done_at.values(), default=0.0)
        # Outputs not there are waited for, however short their making is predicted: a
        # build's estimate, or the time left of a run past its own, may be 0.
        return max(ready_s, NOT_THERE_S), missing, replay_s

    def _unbuildable_reason(self, c: CandidateShard, hosts: list[_WorkerState]) -> str:
        """Why `c` can obtain its needed builds on none of `hosts`: `host-build-failed` when a build
        failed on any host that could run it, else the eligibility reason (e.g. `no-exclusive`)."""
        if any(w.waits_for_pressure(c) for w in hosts):
            return "mem"
        inelig: list[str] = []
        need = self._builds_before(c.job_id, c.shard_id)
        for w in hosts:
            on = self._builds_on(c.job_id, need, w.host)
            for b, o, state, _ in on.steps:
                got = None if state is None else state[0]
                if got == "failed":
                    return "host-build-failed"
                if got is None or (got == "pending" and not fetch_source(
                        (self.build_rows.get((c.job_id, b, w.host)) or {}).get("via"))):
                    if (why := w.ineligible_reason(o, w.host)) is not None:
                        inelig.append(why)
        return inelig[0] if inelig else "host-build-failed"

    def _may_build(self, c: CandidateShard, build: CandidateShard, w: _WorkerState) -> bool:
        """Whether `c`, placed on `w`, would have `build` made there: its memory fits `w` when empty,
        or `w` has the most room of the hosts that may run both and lack none of the builds `c` needs
        for good. So a build is not made where it would outgrow the host while `c` can go where it fits,
        and `c` always has one host to go to."""
        if w.fits_when_empty(build, self.plan.cfg):
            return True
        need = self._builds_before(c.job_id, c.shard_id)
        both = [h for h in self.plan._hosts_of(c) if h.ineligible_reason(build, None) is None
                and not any((self.host_builds(c.job_id, b, h.host) or (None,))[0] == "failed" for b in need)]
        return w is max(both, key=lambda h: h.total_room_gib, default=w)

    def _archive_cand(self, job_id: str, b: str, host: str, src: str) -> CandidateShard | None:
        """The row that packs build `b`'s outputs on `src` (`host` is `src`) or fetches them from
        there to `host`, as a candidate for its estimates and admission wait. None without the
        identity of the sources `b` was built from on `src`."""
        specs = self._facts(job_id)[0]
        sid = pack_id(b, src) if host == src else instance_id(b, host)
        spec = specs.get(sid)
        if spec is None or spec.get("archive") is None:
            row = self.build_rows.get((job_id, b, src))
            if row is None or not row.get("source"):
                return None
            got = self.shard_cands.get((job_id, sid))
            if got is not None:  # made before: `_shard_cand` returns it whatever the spec
                return got
            spec = archive_row_spec(specs, b, host, src, job_roots(self.plan.jobs_by_id[job_id]["manifest"]),
                                    str(row["source"]), row.get("out_bytes"))
        return self._shard_cand(job_id, sid, spec)

    def _archive_s(self, job_id: str, b: str, host: str, src: str) -> float | None:
        """The predicted duration of the row that packs build `b`'s outputs on `src` (`host` is
        `src`) or fetches them from there to `host`, on its host: its own estimate there, from its
        history (`queue-archive:pack`, `queue-archive:fetch`), before its first run from the bytes of
        the outputs on `src` (`archive.first_estimate_s`, `archive_row_spec`). None without the identity of the sources `b`
        was built from on `src`."""
        cand = self._archive_cand(job_id, b, host, src)
        return None if cand is None else cand.est_on(host).expected_s

    def _pack_s(self, job_id: str, b: str, src: str) -> float | None:
        """When an unstarted pack of `b`'s outputs on `src` finishes: its wait on `src` (cores,
        admission floor, memory) plus its predicted duration there, or infinity when `src` cannot
        admit it. Every shard after `b` asks for it on each host without `b`: it is kept until the
        next placement on `src`."""
        if self.tails.get(src):
            self._simulate(self.workers_by_host[src])
        kept = self.pack_ends.setdefault(src, {})
        if (job_id, b) not in kept:
            kept[(job_id, b)] = self._pack_end_s(job_id, b, src)
        return kept[(job_id, b)]

    def _pack_end_s(self, job_id: str, b: str, src: str) -> float | None:
        """`_pack_s`, computed anew."""
        pcand = self._archive_cand(job_id, b, src, src)
        if pcand is None:
            return None
        pack_s = pcand.est_on(src).expected_s
        src_w = self.workers_by_host.get(src)
        if src_w is None:
            return pack_s
        if src_w.ineligible_reason(pcand, src) is not None or not self.plan._admits_when_empty(pcand, src_w):
            return math.inf
        return self._start_s(src_w, pcand, 0.0) + pack_s

    def _fetch_s(self, job_id: str, b: str, host: str) -> tuple[str, float, float] | None:
        """The host build `b`'s outputs may be fetched from to `host`, when their archive is
        packed (0 packed, a running pack's remaining time, else its source-host wait plus pack
        estimate, `_pack_s`) and the fetch's estimate on `host`; None when none may."""
        key = (job_id, b, host)
        if key not in self.sources:
            self.sources[key] = self._source(job_id, b, host)
        got = self.sources[key]
        if got is None:
            return None
        src, packed_in = got
        if packed_in is None:
            packed_in = self.packs_in_flight.get((job_id, b, src))
            if packed_in is None:
                packed_in = self._pack_s(job_id, b, src)
        if key not in self.fetch_ests:
            self.fetch_ests[key] = self._archive_s(job_id, b, host, src)
        fetch_s = self.fetch_ests[key]
        if packed_in is None or fetch_s is None or math.isinf(packed_in):
            return None
        return src, max(0.0, float(packed_in)), fetch_s

    def _source(self, job_id: str, b: str, host: str) -> tuple[str, float | None] | None:
        """Where build `b`'s outputs may be fetched from to `host` (`plan(fetch_from=...)`), None from
        nowhere: also when they do not travel (`outputs_travel`)."""
        if self.plan.fetch_from is None or not outputs_travel(
                self._facts(job_id)[0][b], job_roots(self.plan.jobs_by_id[job_id]["manifest"])):
            return None
        return self.plan.fetch_from(job_id, b, host)

    def _option(self, w: _WorkerState, c: CandidateShard, ready_s: float, missing: dict[str, tuple[float, str | None]],
                *, exact: bool = False) -> tuple[float, float, float, dict[str, tuple[float, str | None]]]:
        """`c` on `w`: its start, run and ready time there, and the builds missing. While `w` has a
        tail the start is its lower bound (`_least_s`), unless `exact`, or `w` may never admit it."""
        if exact or not self.plan._admits_when_empty(c, w):
            self._simulate(w)
        start_s = self._least_s(w, c, ready_s) if self.tails.get(w.host) else self._start_s(w, c, ready_s)
        start_s = self._behind_s(w, c, start_s, ready_s)
        return start_s, self._run_s(w, c, start_s), ready_s, missing

    def _best(
        self,
        hosts: list[_WorkerState],
        finish: dict[str, float],
        pending_hosts: set[str] | frozenset[str] = frozenset(),
    ) -> _WorkerState:
        return min(
            hosts,
            key=lambda w: (
                finish[w.host],
                0 if w.host in pending_hosts else 1,
                -(w.cpu_avail - self.placed_cores.get(w.host, 0.0)),
            ),
        )

    def _hold_lost_why(self, c: CandidateShard, host: str,
                       options: Mapping[str, tuple[float, float, float, Any]]) -> str | None:
        """Why `c`, which holds room on `host`, can start there no more: `gone` (offline, or it
        may not run it), `drain` (it drains for an exclusive shard), `host-build-failed` (a build it
        needs failed there) or `mem-never` (its memory does not fit there); None while it can."""
        if host not in options:
            return "gone"
        if not self.plan._usable(self.workers_by_host[host], c):
            return "drain"
        _, run_s, ready_s, _ = options[host]
        return "host-build-failed" if math.isinf(ready_s) else "mem-never" if math.isinf(run_s) else None

    def _leaves_build(self, c: CandidateShard, last: str) -> bool:
        """Whether a build `c` needs was asked for or runs on `last`, as this plan found it: when `c`
        moves away, that run may be one no shard uses."""
        return any((self.host_builds(c.job_id, b, last) or (None,))[0] in ("pending", "running")
                   for b in self._builds_before(c.job_id, c.shard_id))

    def _left_why(self, c: CandidateShard, last: str, host: str,
                  options: Mapping[str, tuple[float, float, float, Any]], pick_from: list[_WorkerState]) -> str:
        """Why `c`, last placed on `last`, is now placed on `host`, for the log: `gone` (`last` is
        offline or may not run it), `host-build-failed` (a build it needs failed there), `mem-never`
        (its memory does not fit there), `builds-elsewhere` (its builds have started on other hosts,
        not there, and it would not finish there sooner by `JOIN_GAIN_S`); else what its start there
        waits for: `cpu`, `host-build`, `mem` or `floor` (a writer, backpressure, an exclusive shard);
        `replay` when it would finish there no later than on `host`, but for the charge of a build to
        ask for (`JOIN_GAIN_S`); `sooner` when it could start there at once."""
        if last not in options:
            return "gone"
        start_s, run_s, ready_s, _ = options[last]
        if math.isinf(ready_s):
            return "host-build-failed"
        if math.isinf(run_s):
            return "mem-never"
        w = self.workers_by_host[last]
        if all(x is not w for x in pick_from):
            return "builds-elsewhere"
        if start_s + run_s <= options[host][0] + options[host][1]:
            return "replay"
        if start_s <= 0.0:
            return "sooner"
        return self._start_why(w, c, start_s, ready_s)

    def _start_why(self, w: _WorkerState, c: CandidateShard, start_s: float, ready_s: float) -> str:
        """What the start of `c` on `w` in `start_s` waits for: `host-build` (its builds, there in
        `ready_s`), `cpu`, `floor` (a writer, backpressure, an exclusive shard) or `mem`."""
        if ready_s >= start_s:
            return "host-build"
        cores_s = self._cores_wait_s(w, c)
        if cores_s >= start_s or (cores_s > 0.0 and cores_s + self.kept_s.get(w.host, 0.0) >= start_s):
            return "cpu"
        return "floor" if self._floor_s(w, c) >= start_s else "mem"

    def _ask(self, c: CandidateShard, host: str, missing: dict[str, tuple[float, str | None]]) -> None:
        """Ask for the builds `c` needs on `host` that are not there and not asked for: each once
        per (job, build, host) in this pass, which the placements after it see in flight; one
        fetched from a host whose archive is neither packed, packing nor asked for (no live row
        `B#pack@S`) asks that pack once."""
        for b, (done_at, src) in missing.items():
            self.in_flight[(c.job_id, b, host)] = done_at
            self.plan.res.asked_by[(c.job_id, b, host)] = {
                "asked_by": c.shard_id, "waited_s": _secs(self.plan.now - c.ready_at),
                **self.start_waits.get((c.job_id, c.shard_id), {})}
            self.plan.res.host_builds.append((c.job_id, b, host))
            if src is None:
                continue
            self.plan.res.fetch[(c.job_id, b, host)] = src
            pk = (c.job_id, b, src)
            if (pk not in self.packs_in_flight and self.plan.fetch_from is not None
                    and self.plan.fetch_from(c.job_id, b, host) == (src, None)
                    and not any(sh["shard_id"] == pack_id(b, src) and sh["state"] not in ("cancelled", "skipped")
                                for sh in self.plan.jobs_by_id[c.job_id]["shards"])):
                pack_s = self._pack_s(c.job_id, b, src)
                assert pack_s is not None  # `_fetch_s` chose this source with it
                self.packs_in_flight[pk] = pack_s
                self.plan.res.packs.append(pk)

    def _note_wait(self, w: _WorkerState, c: CandidateShard, start_s: float, ready_s: float, *, least: bool) -> None:
        """Keep what the start of `c` on `w`, where its builds are not, waits for, as the work ahead
        stands before it is placed. `least`: `c` joins the tail of `w` and `start_s` is a lower bound
        (`_least_s`), so its builds bind the start only when they come after the work simulated there."""
        why = self._start_why(w, c, start_s, ready_s)
        if least and why == "host-build" and ready_s < self._drain_s(w):
            why = "cpu"
        self.start_waits[(c.job_id, c.shard_id)] = {
            "ready_s": _secs(ready_s), "start_s": _secs(start_s), "start_why": why, **({"least": True} if least else {})}

    def _build_wait_reason(self, c: CandidateShard) -> str:
        """What `c`, whose builds are not on its host, waits for: `cpu`, `mem` or `floor` while its start
        there waits longer for that than for them (`_start_why`); else `host-build`: placement asked
        for each missing one, as they bind its start."""
        return str(self.start_waits.get((c.job_id, c.shard_id), {}).get("start_why", "host-build"))

    def hold(self, c: CandidateShard) -> None:
        """Room is held for `c` (`_aged_hold`): the builds it lacks on its host are asked for now,
        whatever else it waits for, so that no room is kept for outputs nobody makes; and their rows
        there are the hold while they wait (`_Hold`)."""
        if c.builds_in_s <= 0.0 or c.target is None:
            return
        self.pack_ends.clear()  # picking may have changed the hosts since the pass
        host = c.target
        asked = {b: m for b, m in self.missing.get((c.job_id, c.shard_id), {}).items()
                 if (c.job_id, b, host) not in self.in_flight}
        if asked:
            self._ask(c, host, asked)
        self.plan.holder.builds = frozenset(instance_id(b, host) for b in self._builds_before(c.job_id, c.shard_id))

    def note_asks(self, held: CandidateShard | None, shadow_s: float) -> None:
        """For the log only: notes on each build this plan asks for on a host what its row there needs, and
        why that host does not take it now (`_asked_needs`). It cannot fail the plan: a build whose
        notes raise has none, said once per process."""
        for (job_id, b, host), by in self.plan.res.asked_by.items():
            try:
                by.update(self._asked_needs(job_id, b, host, held, shadow_s))
            except Exception as e:  # never fail a plan over a log field
                if not _Placement.asks_failed:
                    print(f"queue: the needs of a build asked for are left out of the log: {e!r}", file=sys.stderr, flush=True)
                _Placement.asks_failed = True

    def _asked_needs(self, job_id: str, b: str, host: str, held: CandidateShard | None, shadow_s: float) -> dict[str, Any]:
        """The cores and memory build `b`'s row on `host` needs, and why that host does not take it now,
        after this plan's starts and beside the room held for `held`: the reason picking would give the
        row (`_aged_check`); `host-build` for a fetch whose archive is not packed; None when the host has
        room, and the next plan may start it. Empty when the plan does not know the row or its archive.
        It asks no new estimate: placement has weighed each of these builds on that host."""
        plan = self.plan
        src = plan.res.fetch.get((job_id, b, host))
        made = self._shard_cand(job_id, b) if src is None else self._archive_cand(job_id, b, host, src)
        source = None if src is None else self.sources.get((job_id, b, host))
        w = self.workers_by_host.get(host)
        if made is None or w is None or (src is not None and source is None):
            return {}
        iid = instance_id(b, host)
        row = replace(made, shard_id=iid, spec={**made.spec, "id": iid, "instance_of": b}, target=host, build_key=None)
        why = w.ineligible_reason(row, host)
        if why is None and source is not None and source != (src, 0.0):
            why = "host-build"
        if why is None:
            own = held is not None and held.job_id == job_id and iid in plan.holder.builds
            try:
                why = plan._aged_check(row, () if held is None or own else ((held, shadow_s),))[1]
            finally:
                plan.host_why.pop((job_id, iid), None)  # the check's own notes: the row is no candidate yet
        return {"need_cores": round(row.est_on(w.name).cores, 2),
                "need_gib": round(load_on(row, w.name, plan.cfg).committed_gib, 2), "not_now": why}

    def waits_on(self) -> dict[tuple[str, str], LastPlacement]:
        """`PlanResult.waiting_on`, once picking is done."""
        out: dict[tuple[str, str], LastPlacement] = {}
        for c in self.plan.pool_cands:
            key = (c.job_id, c.shard_id)
            if c.worker is not None or c.spec.get("instance_of"):  # started, or bound
                continue
            if c.target is None or c.placed is None:
                self.plan.res.placed_unknown += 1
                continue
            last = self.last_placed[key] if key in self.plan.res.left else None
            out[key] = LastPlacement(
                host=c.target, ready_at=c.ready_at,
                builds_at=self.plan.now + c.builds_in_s if c.builds_in_s > 0.0 else None,
                why=self.plan.res.blocked_reasons.get(key),
                ests=c._on if isinstance(c._on, _KeptEstimates) else _KeptEstimates(c._on),
                placed=c.placed if last is None else last.placed, plans=0 if last is None else last.plans + 1)
        return out

    def _order(self) -> list[CandidateShard]:
        """The candidates in the order they are placed: stage 3's, but the exclusive shard a host drains
        for goes before those the drain holds back (its class or a lower one, `_usable`). They start
        there only after it, so they are no work ahead of it: counted so, its start would wait for them, its
        missing builds would never bind it, and nothing would ask for them on the empty host."""
        order = sorted(self.plan.pool_cands, key=self.plan._fair_order)
        lead = self.plan.drain_lead
        at = next((i for i, c in enumerate(order) if c is lead), None)
        if lead is not None and at is not None:
            del order[at]
            order.insert(next((i for i, c in enumerate(order) if PRIO_RANK[c.prio] >= PRIO_RANK[lead.prio]), len(order)), lead)
        return order

    def run(self) -> None:
        """Place the candidates that may start (above): their targets, the builds they ask for,
        and those no host may run (out of `pool_cands`). Beside those it places in any case
        (`_to_place`), it places the first of each class, that is of the shards of one priority class
        that the same hosts may run: `placement_touch_cap` of them where it is set; else `PLACE_LEAST`,
        and more while one of those hosts has room left, up to `PLACE_PER_CORE` for each core free. The
        others it leaves where they are (`_leave`)."""
        unplaceable: set[tuple[str, str]] = set()
        order = self._order()
        to_place = self._to_place(order)
        cap = self.plan.cfg.placement_touch_cap
        first = PLACE_LEAST if cap is None else cap
        if cap is None:
            cap = max(PLACE_LEAST, math.ceil(PLACE_PER_CORE * sum(w.cpu_avail for w in self.plan.worker_states)))
        placed_of: dict[tuple[str, ...], int] = {}  # by class: how many of it were placed, but for `to_place`
        for c in order:
            key = (c.job_id, c.shard_id)
            if key in self.targets:
                continue
            if key not in to_place:
                may_run = [w for w in self.plan.worker_states if w.ineligible_reason(c, None) is None]
                cls = (c.prio, *(w.host for w in may_run))
                n = placed_of.get(cls, 0)
                if (n >= cap or (n >= first and not self._has_room(may_run))) and self._leave(c):
                    continue
                placed_of[cls] = n + 1
            self.plan.res.placed_touched += 1
            if c.target is not None:
                # Bound to its host (an instance row): its work holds that host from here in this
                # order, and it waits there for the builds it needs (an instance's builds before it).
                bound = self.workers_by_host.get(c.target)
                if bound is not None and bound.ineligible_reason(c, c.target) is None:
                    ready_s, missing, _ = _timed(self.fn_ms, "ready_times", self._ready_s, c, bound)
                    if math.isinf(ready_s):
                        why = self._unbuildable_reason(c, [bound])
                        if why == "host-build-failed":
                            self.plan.res.build_failed.append(key)
                        self.plan.res.blocked_reasons[key] = why
                        unplaceable.add(key)
                    else:
                        is_pack = PACK_MARK in c.shard_id and bool(c.spec.get("instance_of"))
                        if not is_pack and self._is_tail(bound):
                            c.est_on(bound.name)  # asked for all the same: the estimates kept do not depend on the tail
                            if ready_s > 0.0:
                                self._note_wait(bound, c, self._least_s(bound, c, ready_s), ready_s, least=True)
                            self.tails.setdefault(bound.host, collections.deque()).append((c, ready_s))
                        else:
                            self._simulate(bound)
                            start_s = self._start_s(bound, c, ready_s)
                            run_s = self._run_s(bound, c, start_s)
                            if ready_s > 0.0:
                                self._note_wait(bound, c, start_s, ready_s, least=False)
                            if is_pack:
                                self.packs_in_flight.setdefault(
                                    (c.job_id, str(c.spec["instance_of"]), bound.host), start_s + run_s,
                                )
                            self._place_on(bound, c, start_s, run_s)
                        self._ask(c, bound.host, missing)
                        if ready_s > 0:
                            self.targets[key] = {"host": bound.host, "ready_s": _secs(ready_s)}
                            c.placed = self.targets[key]
                            c.builds_in_s = ready_s
                continue
            hosts = [w for w in self.plan.worker_states
                     if not w.waits_for_pressure(c) and w.ineligible_reason(c, None) is None]
            if not hosts:
                unplaceable.add(key)
                continue
            # Per host: start, run, ready, and the builds missing.
            options: dict[str, tuple[float, float, float, dict[str, tuple[float, str | None]]]] = {}
            replay: dict[str, float] = {}  # per host: the replay still to ask for there
            in_tail = False
            # All ready times first: a pack asked for may simulate the tail of its host (`_pack_s`).
            ready = {w.host: _timed(self.fn_ms, "ready_times", self._ready_s, c, w) for w in hosts}
            for w in hosts:
                ready_s, missing, replay[w.host] = ready[w.host]
                if len(hosts) == 1 and self._is_tail(w):
                    # Its builds are asked for only when they bind its start (below): then it is simulated.
                    in_tail = not missing or ready_s < self._behind_s(w, c, self._least_s(w, c, 0.0), 0.0)
                if in_tail:
                    start_s = self._behind_s(w, c, self._least_s(w, c, ready_s), ready_s)
                    options[w.host] = (start_s, self._run_s(w, c, start_s), ready_s, missing)
                else:
                    options[w.host] = self._option(w, c, ready_s, missing, exact=len(hosts) == 1)
            if all(math.isinf(v[2]) for v in options.values()):
                why = self._unbuildable_reason(c, hosts)
                if why == "host-build-failed":
                    self.plan.res.build_failed.append(key)
                self.plan.res.blocked_reasons[key] = why
                unplaceable.add(key)
                continue
            need = self._builds_before(c.job_id, c.shard_id)
            pick_from = hosts
            if any(math.isinf(v[1]) or math.isinf(v[2]) for v in options.values()):
                pick_from = [w for w in hosts if not math.isinf(options[w.host][1]) and not math.isinf(options[w.host][2])] or hosts
            pending_hosts: set[str] = set()
            newcomers: list[_WorkerState] = []  # they join `pick_from` by their gain
            if need:
                built: list[_WorkerState] = []
                started: list[_WorkerState] = []
                for w in hosts:
                    on = self._builds_on(c.job_id, need, w.host)
                    if on.pending:
                        pending_hosts.add(w.host)
                    if math.isinf(options[w.host][0] + options[w.host][1]):
                        continue
                    if on.there:
                        built.append(w)
                    elif on.started:
                        started.append(w)
                    else:
                        newcomers.append(w)
                if started:
                    pick_from = built + started
                else:
                    newcomers = []  # all hosts are in `pick_from`
            holder = self.plan.holder
            if holder.last is not None and key == (holder.last.job_id, holder.last.shard_id):
                holder.lost_why = self._hold_lost_why(c, holder.last.host, options)
                if holder.lost_why is None:
                    pick_from, newcomers = [self.workers_by_host[holder.last.host]], []
                    holder.others = [w for w in hosts if w.host != holder.last.host and options[w.host][2] <= 0.0]
            while True:
                # The start waits for the builds already: the charge is no second price of them.
                finish = {h: v[0] + v[1] for h, v in options.items()}
                cost = {h: f + (JOIN_GAIN_S if replay[h] > 0.0 else 0.0) for h, f in finish.items()}
                soonest = min(pick_from, key=lambda w: finish[w.host])
                may_take = pick_from + [w for w in newcomers if cost[w.host] < finish[soonest.host]]
                best = self._best(may_take, cost, pending_hosts)
                if in_tail:
                    break
                bound = best
                if not self.tails.get(best.host):
                    # Exact, but a host ahead of it may be kept out by a finish that is a lower bound.
                    if all(cost[w.host] > cost[best.host] for w in newcomers) or not self.tails.get(soonest.host):
                        break
                    bound = soonest
                # The least cost is a lower bound: simulate more of the tail there, until another
                # host is ahead of the bound or it is exact.
                self._simulate(bound, TAIL_STEP)
                options[bound.host] = self._option(bound, c, *options[bound.host][2:])
            start_s, run_s, ready_s, missing = options[best.host]
            last = self.planned.get(key)
            if last is not None and last != best.host:
                if last in options and self.tails.get(last):  # the log names what its start there waits for
                    options[last] = self._option(self.workers_by_host[last], c, *options[last][2:], exact=True)
                why = self._left_why(c, last, best.host, options, may_take)
                if self._leaves_build(c, last):
                    self.plan.res.replans.append((*key, last, best.host, why))
                else:
                    self.plan.res.replans_other[why] = self.plan.res.replans_other.get(why, 0) + 1
            least = sorted(h for h in options if self.tails.get(h) or (in_tail and h == best.host))
            if missing or ready_s > 0.0:
                self._note_wait(best, c, start_s, ready_s, least=in_tail)
            if in_tail:
                self.tails.setdefault(best.host, collections.deque()).append((c, ready_s))
            else:
                self._place_on(best, c, self.simulated_s[best.host], run_s)
            # The builds are asked for only when their outputs bind its start there: while it waits
            # there for cores, a core floor or memory longer, its placement may still change (it is
            # revised every tick), and a build asked for now would be one it does not need. Once
            # it is old enough to hold room there, they are asked for all the same (`hold`).
            if ready_s >= start_s:
                self._ask(c, best.host, missing)
            self.missing[key] = missing
            c.builds_in_s = ready_s
            c.target = best.host
            c.placed = self.targets[key] = {
                "host": best.host, "start_s": _secs(start_s), "run_s": _secs(run_s),
                **({"ready_s": _secs(ready_s)} if ready_s > 0 else {}),
                "finish_s": {h: _secs(v[0] + v[1]) for h, v in options.items()},
                **({"replay_s": {h: _secs(s) for h, s in replay.items() if s > 0}} if any(replay.values()) else {}),
                **({"least": least} if least else {})}
        if self.fn_ms is not None:
            self.fn_ms["tail_left"] = [0.0, 0.0, sum(map(len, self.tails.values()))]
        self.plan.res.placed = self.targets
        for (job_id, sid), where in self.targets.items():
            specs = self._facts(job_id)[0]
            if (specs.get(sid) or {}).get("instance_of"):
                continue
            host = where.get("host")
            for b in self._builds_before(job_id, sid) if host is not None else ():
                if (self.host_builds(job_id, b, host) or (None,))[0] != "done":
                    key = (job_id, b, host)
                    self.plan.res.wanted.add(key)
                    self.plan.res.wanted_since[key] = min(self.plan.res.wanted_since.get(key, math.inf),
                                                          self.shard_cands[(job_id, sid)].ready_at)
        # A shard placed on a host its build outputs have not reached waits there for them. It
        # stays a candidate, and may hold room (`_aged_hold`), unless they never come (one failed there).
        for c in self.plan.pool_cands:
            if c.builds_in_s > 0.0:
                if math.isinf(c.builds_in_s):
                    self.plan.res.blocked_reasons[(c.job_id, c.shard_id)] = "host-build-failed"
                    unplaceable.add((c.job_id, c.shard_id))
                else:
                    self.plan.res.blocked_reasons[(c.job_id, c.shard_id)] = self._build_wait_reason(c)
        if unplaceable:
            # No host may run it (or, for a unit, all of its shards): when no online host has every
            # capability it requires, it waits for one (`needs_reason`).
            for c in self.plan.pool_cands:
                if (c.job_id, c.shard_id) in unplaceable and (c.job_id, c.shard_id) not in self.plan.res.blocked_reasons:
                    self.plan.res.blocked_reasons[(c.job_id, c.shard_id)] = self.plan._no_host_reason(c)
            self.plan.pool_cands = [c for c in self.plan.pool_cands if (c.job_id, c.shard_id) not in unplaceable]


def _timed(fn_ms: dict[str, list[float]] | None, name: str, fn: Callable[..., Any], /, *args: Any,
           **kwargs: Any) -> Any:
    """`fn(*args, **kwargs)`; its time is added to `fn_ms[name]` (`plan(fn_ms=...)`)."""
    if fn_ms is None:
        return fn(*args, **kwargs)
    wall, cpu = time.perf_counter(), time.thread_time()
    got = fn(*args, **kwargs)
    into = fn_ms.setdefault(name, [0.0, 0.0, 0])
    into[0] += 1000.0 * (time.perf_counter() - wall)
    into[1] += 1000.0 * (time.thread_time() - cpu)
    into[2] += 1
    return got


def plan(
    *,
    jobs: list[dict[str, Any]],
    running: list[RunningShardView],
    accounts: Accounts,
    history: History,
    cfg: QueueConfig,
    now: float,
    workers: list[WorkerView],
    hold_allow: set[str] | None = None,
    estimate: Callable[[CandidateShard, str | None], PlanEstimate] | None = None,
    fetch_from: Callable[[str, str, str], tuple[str, float | None] | None] | None = None,
    reached: Mapping[tuple[str, str], float] | None = None,
    hosts_away: bool = False,
    rooms_watched: bool = False,
    last_hold: AgedHold | None = None,
    planned: Mapping[tuple[str, str], str] | None = None,
    last_placed: Mapping[tuple[str, str], LastPlacement] | None = None,
    fn_ms: dict[str, list[float]] | None = None,
    pin_told: Collection[str] = (),
) -> PlanResult:
    """Pure 4-stage scheduling planner returning shards to start and per-shard wait reasons.
    `workers`: the capacity views of the build servers (`queue worker`s, the coordinator's
    included) online; `running` holds the shards running on them (each names its worker).
    `estimate`: a candidate's estimate on a worker (by name), the queue's predictor's
    (`Predictor.plan_estimate`), asked at its first use for that pair; when omitted, the default's
    from `history` (`default_plan_estimate`), one for every worker. `history` also gives the
    measured peak a started shard's kill cap is set from (containment, not planning).
    Where a job's build outputs are is its `build_hosts` rows (`build_outputs`): a host that lacks
    them may build them (`ready_s`), each shard is placed on its own, and `PlanResult.host_builds`
    names the builds a placement needs on a host.
    `fetch_from` (archive transfer, docs/queue.md): for a build whose outputs
    host h lacks, `(job id, build shard id, h)` -> `(source host, seconds until its archive is
    packed: 0.0 packed, the remaining time of a pack running, None not started)` when another host
    may ship them, else None. A missing build then comes by archive when that is done sooner than
    building it there, by the pack's and the fetch's own estimates on their hosts (`PlanResult.fetch`;
    a pack the job has no row for is asked once, `PlanResult.packs`).
    `reached`: by `size_key`, the size in GiB an attempt of a shard had reached when its host's
    memory ended it: a lower bound of what it needs, on every host.
    `hosts_away`: a worker that was online lately is not in `workers`, so that none of them holds a
    shard does not say that none can.
    `rooms_watched`: the rooms the workers have had (`WorkerView.max_room_gib`) are those of the whole
    window: only then the last runs of a command alone say that no host can hold it.
    `last_hold`: the last plan's hold (`PlanResult.aged_hold`), which this one goes on with until its
    shard starts (`_Plan._go_on_holding`). None: there was none, or it is not known (a restart).
    `planned`: for the log only, the host each waiting shard was last placed on, by `(job id, shard
    id)`: those placed on another one now are `PlanResult.replans` and `replans_other`. No decision reads it.
    `last_placed`: where the last plan had each waiting shard wait (`PlanResult.waiting_on`): of a long
    backlog this one places only some anew and leaves the others there (`_Placement.run`). None: every
    shard is placed.
    `fn_ms`: for the log only, filled with the time of the plan's longest functions and their parts
    (docs/queue.md, "Host CPU in the tick event"): by name, the wall-clock and this thread's CPU
    milliseconds and the number of calls. No decision reads it.
    `pin_told`: the jobs `PlanResult.pin_waits` leaves out."""
    if fn_ms is not None and estimate is not None:
        estimate = functools.partial(_timed, fn_ms, "estimates", estimate)
    p = _Plan.of(jobs=jobs, running=running, accounts=accounts, history=history, cfg=cfg, now=now, workers=workers,
                 hold_allow=hold_allow, estimate=estimate, fetch_from=fetch_from, reached=reached, hosts_away=hosts_away,
                 rooms_watched=rooms_watched, last_hold=last_hold)
    _timed(fn_ms, "candidates", p._candidates)
    if not p.candidates:
        p.res.aged_hold_end = last_hold and "gone"
        p.res.host_waits = _host_waits_summary(p.ready_cands, p.worker_states, p.res, {}, p.host_why, lambda w, c: True)
        return p.res
    placement = _timed(fn_ms, "placement_facts", _Placement, p, planned or {}, last_placed or {}, fn_ms=fn_ms)
    placement.pressure_waits()
    _timed(fn_ms, "admission", p._admission)
    p.pool_cands = _timed(fn_ms, "drop_too_large", p._drop_too_large, p.pool_cands)
    _timed(fn_ms, "_Placement.run", placement.run)
    p._note_first_builds()
    held, shadow_time = _timed(fn_ms, "_aged_hold", p._aged_hold)
    if held is not None:
        placement.hold(held)
    _timed(fn_ms, "_fair_share", p._fair_share, held, shadow_time)
    if held is not None and any(c is held for c in p.res.starts):  # there was room for it at its turn
        p.res.aged_hold, p.res.aged_hold_end = None, p.res.aged_hold_end or (last_hold and "started")
    p._pin_waits(held, shadow_time, pin_told)
    placement.note_asks(held if p.res.aged_hold is not None else None, shadow_time)
    p.res.waiting_on = placement.waits_on()
    p.res.host_waits = _timed(fn_ms, "host_waits", _host_waits_summary, p.ready_cands, p.worker_states, p.res,
                              p.res.placed, p.host_why, p._usable)
    return p.res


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
    host (a worker's name), `eligible` those it could take (bound to it, or not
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
                       or ("mem" if w.waits_for_pressure(c) else None)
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


def extract_error_lines(log: str | None, *, max_lines: int = 8, max_chars: int = 140) -> list[str]:
    """Extract focused, deduplicated error lines from a shard's log (its text, as the
    coordinator keeps it: `attempt_files.log_text`), skipping benign lines like '0 failed'."""
    if not log:
        return []
    lines = log.splitlines()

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
