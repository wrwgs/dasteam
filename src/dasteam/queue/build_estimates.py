# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Two estimates for a build: one where its outputs are already there, one where it must build
(docs/prediction.md, "Two estimates for a build").

The runs of one build command are of two kinds: a second when the outputs are there, minutes when
they are not. One median over both is wrong for both. Which kind the next run is depends on the
host: has this host already built this command on the same inputs?

- **The inputs** (`stamp_inputs`, at submit, where the commit is made): a digest of the command and
  of the Git trees of the directories it and the builds before it work in. A shard carries it as
  `build_inputs`; a build with `bound_outputs` carries none, as its outputs are at one checkout's
  path and the host does not tell; nor does one whose directory is not in the job's commits.
- **The record** (`History.built_on`): a successful run with these inputs on this host.
- **The figures** (`figures`): with the record, those of the command's runs that found nothing to
  do; without it, those of its runs that did work, if enough of its runs without the record did.
- **The timeout** (`work_p90_s`): of the runs that did work, whatever the record says.
"""

from __future__ import annotations

import hashlib
import json
import math
import statistics
from typing import Any, Iterable, Mapping, NamedTuple, Sequence

from .manifest import normalize_cmd_tokens

NOOP_CPU_S = 10.0  # a run of at most this many CPU seconds found nothing to do
LAST_RUNS = 20
MIN_RUNS = 3  # fewer runs of a kind give no figures
# A build without the record is planned as one that works when at least this share of its last runs
# without the record did: others find nothing to do for reasons the record does not see.
WORK_SHARE = 0.25
SCAN_RUNS = 2000  # how far back in a command's or family's runs `build_runs` looks for `LAST_RUNS` of a kind
TIMEOUT_FACTOR = 2.0  # a build's timeout is at least this many times the p90 of its runs that did work


def is_build(spec: Mapping[str, Any]) -> bool:
    """Whether shard `spec` runs a build's command (not the pack or fetch of its outputs)."""
    return spec.get("kind") == "build" and not spec.get("archive")


def _builds_before(specs: Mapping[str, Mapping[str, Any]], sid: str) -> list[str]:
    """Build `sid` and the builds it comes after, directly or through other builds."""
    seen: set[str] = set()
    todo = [sid]
    while todo:
        x = todo.pop()
        if x not in seen and x in specs and specs[x].get("kind") == "build":
            seen.add(x)
            todo += [str(a) for a in specs[x].get("after") or []]
    return sorted(seen)


def working_dirs(manifest: Mapping[str, Any]) -> list[str]:
    """The directories the manifest's builds work in: those whose trees `stamp_inputs` needs."""
    return sorted({str(s["cwd"]) for s in manifest["shards"] if is_build(s) and s.get("cwd")})


def stamp_inputs(manifest: dict[str, Any], trees: Mapping[str, str]) -> None:
    """Give each build without `bound_outputs` its `build_inputs`, from the trees of the working
    directories (`source.Snapshot.trees`); none to one with a directory that has no tree."""
    specs = {s["id"]: s for s in manifest["shards"]}
    for sid, sp in specs.items():
        if not is_build(sp) or sp.get("bound_outputs"):
            continue
        own = trees.get(str(sp.get("cwd")))
        before = [trees.get(str(specs[b].get("cwd"))) for b in _builds_before(specs, sid)]
        if own is None or any(t is None for t in before):
            continue
        named = json.dumps([normalize_cmd_tokens(sp["cmd"]), own, sorted({str(t) for t in before})])
        sp["build_inputs"] = hashlib.sha256(named.encode()).hexdigest()[:16]


def inputs_of(spec: Mapping[str, Any]) -> str | None:
    """The `build_inputs` of a shard that runs a build (its pack and fetch rows inherit the field)."""
    return spec.get("build_inputs") if is_build(spec) else None


class Run(NamedTuple):
    """What a finished run measured; `free`: its machine and its own limit left it the CPU it wanted."""

    wall_s: float
    cores: float
    free: bool


class BuildRuns(NamedTuple):
    """The last runs of a command or family, the newest first: the successful ones that found nothing
    to do (`noop`) and that did work (`work`); of those without the record, whether each did work
    (`must`); the wall seconds of those that did work, successful or ended by their timeout, whose
    time is a lower bound (`limits`)."""

    noop: tuple[Run, ...] = ()
    work: tuple[Run, ...] = ()
    must: tuple[bool, ...] = ()
    limits: tuple[float, ...] = ()


def build_runs(rows: Sequence[Mapping[str, Any]], timeout_exit: int) -> BuildRuns:
    """`BuildRuns` of the runs `rows`, the oldest first. A run stored before the record was counts as
    one without it. Reads back until it has `LAST_RUNS` of each, at most `SCAN_RUNS`."""
    noop: list[Run] = []
    work: list[Run] = []
    must: list[bool] = []
    limits: list[float] = []
    for i in range(len(rows) - 1, max(-1, len(rows) - 1 - SCAN_RUNS), -1):
        r = rows[i]
        rc, wall, cores = int(r["exit_code"]), float(r["wall_s"]), float(r["mean_cores"])
        if rc not in (0, timeout_exit):
            continue
        worked = wall * cores > NOOP_CPU_S
        if worked and len(limits) < LAST_RUNS:
            limits.append(wall)
        if rc == 0:
            kind = work if worked else noop
            if len(kind) < LAST_RUNS:
                kind.append(Run(wall, cores, r.get("cpu_contended") == 0))
            if not r.get("outputs_there") and len(must) < LAST_RUNS:
                must.append(worked)
        if min(len(noop), len(work), len(must), len(limits)) >= LAST_RUNS:
            break
    return BuildRuns(tuple(noop), tuple(work), tuple(must), tuple(limits))


class Figures(NamedTuple):
    """A build's expected seconds and cores, both of the same runs, and which those are: `no-op` or `work`."""

    expected_s: float
    cores: float
    runs: str


def _over_time(runs: Iterable[Run]) -> float:
    walls = [(max(0.001, r.wall_s), r.cores) for r in runs]
    return sum(w * c for w, c in walls) / sum(w for w, _ in walls) if walls else 0.0


def figures(command: BuildRuns, family: BuildRuns, there: bool, declared_cores: float) -> Figures | None:
    """The figures of a build with (`there`) or without the record, of its command's runs, else (fewer
    than `MIN_RUNS`) its family's; None without that many. The cores follow `History.measured_cores`:
    runs that got less CPU than they wanted only raise the figure, and alone give at least one core."""
    must = command.must if len(command.must) >= MIN_RUNS else family.must
    works = not there and (not must or sum(must) >= WORK_SHARE * len(must))
    mine, theirs = (command.work, family.work) if works else (command.noop, family.noop)
    runs = mine if len(mine) >= MIN_RUNS else theirs
    if len(runs) < MIN_RUNS:
        return None
    free = [r for r in runs if r.free]
    cores = max(0.25, _over_time(free) if free else min(1.0, float(declared_cores)),
                _over_time(r for r in runs if not r.free))
    return Figures(max(1.0, float(statistics.median(r.wall_s for r in runs))), cores, "work" if works else "no-op")


def work_p90_s(command: BuildRuns, family: BuildRuns) -> tuple[float, int] | None:
    """The 90th percentile of the wall seconds of the runs that did work, and of how many: the larger
    of the command's and its family's, each of `MIN_RUNS` or more; None without either."""
    got = [(sorted(runs.limits)[min(len(runs.limits) - 1, int(0.9 * len(runs.limits)))], len(runs.limits))
           for runs in (command, family) if len(runs.limits) >= MIN_RUNS]
    return max(got, default=None)


def clamped_s(expected_s: float, limit_s: float) -> float:
    """`expected_s`, at most `limit_s`; the limit for one that is not a number."""
    return expected_s if expected_s <= limit_s else limit_s


def finite(v: float) -> float | None:
    """`v` for a JSON line: None when it is infinite or not a number."""
    return round(v, 1) if math.isfinite(v) else None
