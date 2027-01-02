# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The queue's event log: one JSON object per line in `<logs>/queue-<name>.jsonl`, to learn from
how the queue runs (`jq`, pandas). Each line has `t` (epoch seconds) and `ev`:

- `tick`: every dispatcher tick: per worker (`workers`) its CPU, memory and swap and its
  machine's services' memory (`services_mem_gib`, by name) as its heartbeat reports them and
  `mem_model` (what admission assumed of that machine's running shards, see
  `scheduler.mem_model_summary`; with `live_mem_bound` on, also `live_bound_sum_gib` and
  `live_bound_active`), running and waiting shards with wait reasons, and any aged hold
  with its shadow time; `mem_waits`: of the shards waiting for memory (`waits.mem` counts all),
  the first 50 in the plan's order, each `[job, shard, key family, GiB, host]`
  (`scheduler.PlanResult.mem_waits`; absent when none does); `replans`: the waiting shards planned
  on another machine than before that log no `replan` event, counted by its reasons (absent when
  none is); `placed_touched`: how many ready shards its placement pass placed (rows bound to a host
  too), `placed_left`: how many it left where an earlier one had placed them, `ready_missing`: how many
  of the ready times it computed had a build missing, `placed_unknown`: how many waiting shards it had no placement of (0 unless
  the planner has a fault; the next plan places them), and `placed_started`: how many shards it started
  (all five absent when it placed none); `est`: the source of its estimates (`src`), the model's rolls
  and their milliseconds (`rolls`, `ms`), the kept rolls asked again (`memo_hits`), and of these those
  read against the history again since a run was recorded or scored (`reread`); `delivered`: the work delivered over
  the trailing window (`window_s`, `rated_s` standard shard-seconds, `unrated_s` wall seconds of
  commands without standards, and both by worker in `by_worker`; see `delivered.py`).
- `window`: a delivered-work window closed (windows are aligned to multiples of `window_s` in
  epoch time): its `start`, `window_s`, `rated_s`, `unrated_s`, `by_worker`, and `running_mean`,
  the mean number of running shards over its ticks.
- `start`: a shard attempt started: cores declared and learned, typical/bound memory and cap,
  the command's measured mean memory (`mean_gib`, null when unknown),
  expected seconds, wait time, containment backend, and `unprofiled`: the submission noted the
  shard as a recurring command without a `profile` (see `checks.profile_hint`). `est` is the
  estimate it was planned with (`PlanEstimate.to_event`): where the machine's CPU limit of a shard
  (`shard_cpu_cap_factor`) is below the cores it would use, the limited cores, the longer expected
  seconds and `cpu_stretch`, the quotient of the two cores. Of a build, `outputs_there`: whether its
  machine had built the same inputs before, and `build_runs`: the runs its seconds and cores are of,
  `no-op` or `work` (absent: too few of them, the predictor's stand; `build_estimates.py`). Of a doubt
  run `src` is `doubt`, `doubt_cap` its memory cap and `cautious` what it would have reserved
  otherwise (`PlanEstimate.doubted`). `timeout`
  has `p90_s` and `p90_runs` where a build's was raised above the declared one.
- `est_clamped`: an estimate longer than a run may last (`max_shard_s` on the slowest machine) was cut
  to that (`limit_s`): `job`, `shard`, `worker`, `src` (the predictor) and `expected_s` as it was (null:
  not a finite number). Once per attempt of a shard.
- `end`: a shard attempt ended with a receipt: state, exit code, wall and CPU seconds, mean
  cores, peak and time-averaged (`mean_gib`) memory, when the peak was reached (`peak_at_s`),
  oom_killed flag, set against what was expected and reserved; the unit's CPU counters, and
  `cap_cores`, its own CPU limit in cores (`shard_cpu_cap_factor`; null: none).
- `build_closure`: once all of a job's build shards succeed, their first-start to last-end
  elapsed seconds, sum of shard wall seconds, count, and the host of their final attempts when
  they all ran on one host (`host`, null when they ran on several; `single_host` records which).
  This elapsed time includes scheduling gaps and parallelism; it is not
  the build DAG's critical path. Join build `end` events by job/shard/attempt to recover their
  optional `work_done` outcome (false = no work, true = work, absent = unknown).
- `tree_preparation`: worker tree setup and action (`synced`, `reused`, `used`), file count,
  source bytes copied into the object store during this preparation, and logical snapshot bytes.
  Source bytes do not count hard links or rare local hard-link fallback copies. An old marker
  without a logical byte count yields null, not zero.
- `checkout_broken`: a shard's writes did not come back and its worker found the checkout
  broken (`checkout`, its id; `reason`) and removed it; `requeued` says whether the shard runs
  again in another checkout (else it failed, `attempt`, `worker`, `job`, `shard`).
- `write_collision`: a failed shard was refused a file that another shard of its job wrote at the same
  time (`paths`: the `.lake` directories; `beside`: the shards that ran there; `perm_denied` as in
  `end`); `requeued` says whether it runs again (then it has no `end` event), not beside them.
- `preempt`: a running shard evicted by aggregate memory pressure (`host_floor`, `cgroup_floor`,
  `cgroup_psi`, or `cgroup_oom`) and re-queued cleanly (`requeued: true`, idempotent shards).
- `wait`: a waiting shard's reason changed (`old` -> `new`, `old` null when it starts waiting);
  logged only on a change, so a wait is attributed to its reasons afterwards. `host`: the host the
  plan has it wait for (absent: none). With an `only:<host>:<names>` reason, `hosts`: why each online host
  may not run it (`PlanResult.only_hosts`), since that reason names only one of them.
- `host_build`: a build was asked for on a machine that lacks its outputs: `job`, `who`, `build`, `host`,
  `shard` (its row there), `via` (`fetch:<host>`: they come from there), and the shard that asked:
  `asked_by`, `waited_s` (since it was ready), and as the plan predicted them from now, `ready_s` (when
  its builds are there), `start_s` (when it would start there) and `start_why`, what that start waits
  for (`host-build`, `cpu`, `mem`, `floor`); `least`: `start_s` is only a lower bound. A shard asks when its builds
  bind its start (`host-build`), when it holds room, or when it is a build's own row there. Of the
  build's own row (or its fetch's): `need_cores` and `need_gib`, what it needs there, and `not_now`, why
  the host did not take it after the starts of that plan, in the words of a `wait` (`cpu`, `mem`, `pace`,
  `aged-hold`, a backpressure, `jobcap`, ...; `host-build`: a fetch whose archive is not packed yet;
  null: it had room, and the next plan may start it).
- `start_refused`: the plan started a shard on a machine that lacks outputs of a build it needs, and
  the dispatcher did not (`scheduler.builds_not_there`): `job`, `who`, `shard`, `host`, and
  `builds`, the state on that machine of each build not done there (null: not asked for there). The
  shard waits on (`host-build`). Logged once while the same refusal repeats each tick.
- `replan`: a waiting shard is planned on another machine than the last plan that placed it did,
  and a build it needs was asked for or runs on the machine it left, whatever the new one has
  (the tick's `replans` counts the other moves): `job`, `shard`, `from`, `to`, and `reason`, why it
  left `from` (`scheduler._Placement._left_why`):
  what its start there waits for (`cpu`, `mem`, `host-build`, `floor`), `replay` (it would finish
  there no later, but for the builds it would have to ask for), `sooner` (it could start there at
  once), `builds-elsewhere`, `host-build-failed`, `mem-never` or `gone`.
- `prio`: a job moved to another class with `queue prio`: `job`, `who` (its submitter), `by`,
  `old`, `new`, and `approval` (`pending` while a raise to high awaits an architect). Written by
  the store as it records the change, on the host that owns the database, as the dispatcher is.
- `cancel`, `lost` (its processes are gone without a receipt), `kill` (`reason`: `cap`, the
  shard's memory cap; `doubt_cap`, the lower one of a doubt run, which is queued again (`requeued: true`,
  `cautious_gib`: what it then reserves at least, `detail`: both in words); `host_floor`/`cgroup_floor`/
  `cgroup_psi` when non-idempotent or out of preemptions).
- `late`: a run given up as lost reported after all (`worker`, `job`, `shard`, `attempt` of the
  given-up run, `after_s` since it was given up, `kind`: `receipt` or `unit`, `outcome`: `taken`
  (the receipt is the shard's result), `dropped` (the copy ended first, or the run did not succeed: `reason` `copy_ended` or `exit:<rc>`, with `exit`), `adopted` (the unit runs
  again as the shard's) or `killed` (the unit, once), and `copy`: the run again as it stood,
  `ready` (not started), `running` or `ended`). A copy that runs when a receipt is taken is
  `kill` with `reason` `superseded`.
- `limits_restored`: a limit of the queue's cgroup (`file`: `cpu.max`, `memory.max` or
  `memory.high`) held another value than the queue set (`old`) and was written back (`new`), by
  the dispatcher or by a worker (`worker`, its name; logged when the dispatcher reads its state).

The life of a job, from its submission to the reading of its result (`docs/queue.md`, "The life of a
job in the log"), is in these and in fields of `start`, `end`, `wait`, `tree_preparation` and
`writes_applied`. The store writes `submitted`, `unpinned`, `pin_removed`, `refused`, `approval` and `result_read`, on the host
that owns the database; the dispatcher the others:
- `submitted`: a job was stored: `job`, `who`, `team`, `prio`, `shards` (how many), `builds` (of them),
  `approval` (`pending`, `approved` or null) and, from `queue run` and `queue submit`, `submit`: `at` (the
  command began, by the submitter's clock), `compile_s` (manifest made and checked), `commit_s` (the
  workspace's commit made and pushed), and the `recipe` of `queue run`.
- `unpinned`: a stored job takes a second repository without holding it to the commit its tree pins:
  `job`, `who`, `team`, `repository` (its name), `pin`, `commit` (the one taken), `reason`.
- `pin_removed`: `by` took the pin of `job` to `host` off (`queue unpin`): `job`, `who`, `by`, `host`, `reason`.
- `pin_cost`: the pin of `job` to `pin` costs: `shard` had waited `waited_s` there while `room` could have
  taken it; its mail went to `to` as message `msg`. `who`, `reason` (the pin's).
- `refused`: the busy queue refused a submission (`who`, `label`, `after_room`, `waiting`; see
  `add_room_waiter`); `room_mailed`: its submitter got the room mail (`who`, `refusals`, `msg`).
- `approval`: an architect decided a job (`job`, `who`, `by`, `state`: `approved`, `denied` or `refused`).
- `build_usable`: outputs of other jobs' builds became usable for `job`: `builds`, by host.
- `skipped`: `shards` of `job` that end without a start, since one they come after did not succeed.
- `job_end`: `job` ended: `state`, `last` (the shard that ended last) and `created_at`.
- `result_held`: its result mail waits for the submitter's other results; `result_mailed`: the result of
  `jobs` was mailed to `to` as message `msg`, `held_s` after the first of them was held (absent: not held);
  `result_read`: `who` was given that message (`msg`, `job`), `listener`: by its background `msg wait`.

The series log `<logs>/queue-<name>-series.jsonl` has one line per finished shard run whose
receipt carries a series, to model how each command uses resources over its run: `t`, `job`,
`shard`, `attempt`, `worker` (null in an event from before every shard ran on a worker), `who`, `key_exact`, `key_family`,
`kind`, declared `cores`, `wall_s`, `exit`, `peak_gib`, `mean_gib`, `peak_at_s`, `started_at`, and `series`:
`interval_s` and, one value per slot of that many seconds from the start, `mem_gib` (largest
private memory sampled in the slot) and `cpu_cores` (cores used on average in the slot; the
last slot may be partial). The runner starts with 1 s slots and doubles the interval whenever
the run outgrows 240 slots (`runner.RunSeries`), so a run longer than
240 s has 120 to 240 of them.

`start` events and series lines also carry `tokens`, the command's full normalized tokens
(`manifest.normalize_cmd_tokens`; `key_exact` holds the first eight), and series lines the
run's end `state` (`done`, `failed`, `cancelled`), for the run-data file (`runstore.py`).
A series line of a shard that names `inputs` carries `inputs_size` (`files`, `bytes`,
`unknown`; `manifest.inputs_size`), taken once when its job was submitted.

For shards with workload metadata, attempt events and series lines carry `key_workload`
and `workload` (the submitted schema version, ordered items and features). Attempt events
also carry the legacy `key_exact`, `key_family`, and the submission's `inputs_size` when
available. Pair records by job, shard and attempt. The series log retains the features for
offline replay. Tagged build starts are marked with `kind: "build"`. Their completion
events and series lines may carry producer-verified `build_mode`, alongside `work_done` when
available. The `end` and `preempt` events and the series line of any attempt of any kind, failed
ones too, carry `memory_v1` (the measured private and mapped peaks) when measured, `cgroup_peak_gib`
(the shard's unit cgroup's own kernel peak, `memory.peak`: anonymous and file pages together, what
its `memory.max` counts; absent where the backend has none), and `work`, the
quantities the command measured (`outcome.json`; older records have `built_modules` for
`work.modules_built`). Read these outcome fields only from terminal records
and join them to the corresponding start by job, shard and attempt.
The `end` event of a failed shard whose log has a Lake `permission denied (error code: 13)` carries
`perm_denied`: for each file the error names (at most 8), the `lstat` of it and of its directory
(`runner.record_perm_denied`; `docs/queue.md`, "Files a Lake permission failure names").
The `cap_gib` of an `end`, `kill` or `preempt` event is the cap its unit was created with (the
cap the worker's receipt names, else the start event's), and its `bound_gib` the reservation of
the start's estimate: both as the attempt started, also when the dispatcher restarted since.

The event log is rotated at ROTATE_BYTES, the series log at SERIES_ROTATE_BYTES (one previous
file, `.1`, is kept of each). With an archive (`LogArchive`, the queue's `log_archive_gib`), a
rotation moves the previous file into `<logs>/archive/` as `<name>.<rotation epoch ms>` instead
of dropping it; a background thread compresses it to `.gz` and removes the oldest archived
files of the queue past the size bound. Writing never fails a tick: an unwritable log is
skipped.
"""

from __future__ import annotations

import contextlib
import gzip
import json
import os
import shutil
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

ROTATE_BYTES = 64 * 1024 * 1024
SERIES_ROTATE_BYTES = 256 * 1024 * 1024
TRAIN_ROTATE_BYTES = 4 * 1024 * 1024
OUTCOME_ROTATE_BYTES = 32 * 1024 * 1024


class LogArchive:
    """The archive of a queue's rotated logs: `<logs>/archive/<log name>.<epoch ms>[.gz]`.

    `add` moves a rotated file in (a rename, so a tick never waits); one background thread at a
    time compresses the plain files to `.gz` (through `.gz.tmp`, so a crash leaves the plain
    file to be compressed again) and then removes the queue's oldest archived files until they
    take at most `max_bytes`."""

    def __init__(self, logs_dir: Path, queue_name: str, max_bytes: int) -> None:
        self.dir = logs_dir / "archive"
        self.prefixes = (f"queue-{queue_name}.jsonl.", f"queue-{queue_name}-series.jsonl.")
        self.max_bytes = max_bytes
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._again = False

    def add(self, rotated: Path) -> None:
        self.dir.mkdir(parents=True, exist_ok=True)
        name = rotated.name.removesuffix(".1")
        stamp = int(time.time() * 1000)
        while (self.dir / f"{name}.{stamp}").exists() or (self.dir / f"{name}.{stamp}.gz").exists():
            stamp += 1  # two rotations in one millisecond keep both files, in order
        os.replace(rotated, self.dir / f"{name}.{stamp}")
        self.kick()

    def _mine(self) -> list[Path]:
        try:
            return [p for p in self.dir.iterdir() if p.name.startswith(self.prefixes)]
        except OSError:
            return []

    def kick(self) -> None:
        """Start the compression thread when the archive has work (a plain or partial file)."""
        if not any(not p.name.endswith(".gz") for p in self._mine()):
            return
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                self._again = True
                return
            self._thread = threading.Thread(target=self._run, name="log-archive", daemon=True)
            self._thread.start()

    def join(self) -> None:
        with self._lock:
            t = self._thread
        if t is not None:
            t.join()

    def _run(self) -> None:
        while True:
            try:
                self.compress()
                self.bound()
            except OSError:
                pass
            with self._lock:
                if not self._again:
                    self._thread = None
                    return
                self._again = False

    def compress(self) -> None:
        for p in sorted(self._mine()):
            if p.name.endswith(".gz.tmp"):
                p.unlink(missing_ok=True)
        for p in sorted(self._mine()):
            if p.name.endswith((".gz", ".tmp")):
                continue
            tmp = p.with_name(p.name + ".gz.tmp")
            with p.open("rb") as src, gzip.open(tmp, "wb", compresslevel=6) as dst:
                shutil.copyfileobj(src, dst, 1024 * 1024)
            os.replace(tmp, p.with_name(p.name + ".gz"))
            p.unlink()

    def bound(self) -> None:
        def stamp(p: Path) -> int:
            s = p.name.rsplit(".", 2)[-2] if p.name.endswith(".gz") else p.name.rsplit(".", 1)[-1]
            return int(s) if s.isdigit() else 0

        files = sorted((p for p in self._mine() if p.name.endswith(".gz")), key=stamp)
        total = sum(p.stat().st_size for p in files)
        for p in files:
            if total <= self.max_bytes:
                break
            total -= p.stat().st_size
            p.unlink()


class _JsonlLog:
    """Appends JSON lines to `path`, keeping one previous file (`.1`) past the rotation size;
    with an archive, the file `.1` replaces goes to the archive. `observer`, if given, sees
    every record appended (written or not). `rotates` false: the writer leaves the rotation to
    another process, the one that has the archive (the store beside the dispatcher)."""

    def __init__(self, path: Path, archive: LogArchive | None = None,
                 observer: Callable[[dict[str, Any]], None] | None = None, rotates: bool = True) -> None:
        self.path = path
        self.archive = archive
        self.observer = observer
        self.rotates = rotates
        # The dispatcher's tick and its background threads (the git server sweep) append to the same
        # log: the rotation (size check, archive, replace) and the write are one step.
        self._append_lock = threading.Lock()
        self._batch: list[str] | None = None  # the lines of `batch`, by the thread `_batch_of`
        self._batch_of = 0
        self._timed: list[float] | None = None  # where `timed` adds up, for the thread `_timed_of`
        self._timed_of = 0

    @contextlib.contextmanager
    def timed(self, into: list[float]) -> Iterator[None]:
        """Adds to `into` the wall-clock and CPU milliseconds this thread spends appending within
        it, and the number of records."""
        self._timed, self._timed_of = into, threading.get_ident()
        try:
            yield
        finally:
            self._timed = None

    @contextlib.contextmanager
    def batch(self) -> Iterator[None]:
        """The lines this thread appends within it are written at its end, in one write: a tick may
        log hundreds of `wait` events, and each write opens the file."""
        self._batch, self._batch_of = [], threading.get_ident()
        try:
            yield
        finally:
            lines, self._batch = self._batch, None
            if lines:
                self._write("".join(lines))

    def _rotate_bytes(self) -> int:
        raise NotImplementedError

    def _append(self, record: dict[str, Any]) -> dict[str, Any]:
        into = self._timed
        if into is None or self._timed_of != threading.get_ident():
            return self._append_now(record)
        wall, cpu = time.perf_counter(), time.thread_time()
        try:
            return self._append_now(record)
        finally:
            into[0] += 1000.0 * (time.perf_counter() - wall)
            into[1] += 1000.0 * (time.thread_time() - cpu)
            into[2] += 1

    def _append_now(self, record: dict[str, Any]) -> dict[str, Any]:
        line = json.dumps(record, separators=(",", ":"), default=str) + "\n"
        if self._batch is not None and self._batch_of == threading.get_ident():
            self._batch.append(line)
        else:
            self._write(line)
        if self.observer is not None:
            self.observer(record)
        return record

    def _write(self, line: str) -> None:
        try:
            with self._append_lock:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                try:
                    if self.rotates and self.path.stat().st_size + len(line) > self._rotate_bytes():
                        prev = self.path.with_name(self.path.name + ".1")
                        if self.archive is not None and prev.exists():
                            self.archive.add(prev)
                        os.replace(self.path, prev)
                except FileNotFoundError:
                    pass
                with self.path.open("a", encoding="utf-8") as f:
                    f.write(line)
        except OSError:
            pass


class QueueEventLog(_JsonlLog):
    def __init__(self, logs_dir: Path, queue_name: str, archive: LogArchive | None = None,
                 observer: Callable[[dict[str, Any]], None] | None = None, rotates: bool = True) -> None:
        super().__init__(logs_dir / f"queue-{queue_name}.jsonl", archive, observer, rotates)

    def _rotate_bytes(self) -> int:
        return ROTATE_BYTES

    def event(self, ev: str, t: float, **fields: Any) -> None:
        self._append({"t": round(t, 3), "ev": ev, **fields})


class QueueSeriesLog(_JsonlLog):
    def __init__(self, logs_dir: Path, queue_name: str, archive: LogArchive | None = None) -> None:
        super().__init__(logs_dir / f"queue-{queue_name}-series.jsonl", archive)

    def _rotate_bytes(self) -> int:
        return SERIES_ROTATE_BYTES

    def run(self, t: float, **fields: Any) -> dict[str, Any]:
        """One finished run (see the module docstring for its fields); returns the line's record."""
        return self._append({"t": round(t, 3), **fields})


class QueueTrainLog(_JsonlLog):
    """The trainer's log `<logs>/queue-<name>-train.jsonl` (written by `queue train-init` and
    `queue train-serve`, never by the dispatcher): `t`, `phase` (`init`, `online`), and the loss
    over time: `epoch` (init), `runs` and `steps` so far, `loss` (mean quantile loss of the runs
    since the previous line); a `phase` line with `event` marks a start, an end and its counts.
    Rotated at TRAIN_ROTATE_BYTES, one previous file kept, no archive."""

    def __init__(self, logs_dir: Path, queue_name: str) -> None:
        super().__init__(logs_dir / f"queue-{queue_name}-train.jsonl")

    def _rotate_bytes(self) -> int:
        return TRAIN_ROTATE_BYTES

    def line(self, t: float, **fields: Any) -> dict[str, Any]:
        return self._append({"t": round(t, 3), **fields})


class QueueOutcomeLog(_JsonlLog):
    """The outcome log `<logs>/queue-<name>-outcomes.jsonl` (`outcomes.py`): per shard run that ended,
    the model's and the default predictor's predictions made at its start next to its outcome.
    Rotated at OUTCOME_ROTATE_BYTES, one previous file kept, no archive."""

    def __init__(self, logs_dir: Path, queue_name: str) -> None:
        super().__init__(outcome_log_path(logs_dir, queue_name))

    def _rotate_bytes(self) -> int:
        return OUTCOME_ROTATE_BYTES

    def line(self, t: float, **fields: Any) -> dict[str, Any]:
        return self._append({"t": round(t, 3), **fields})


def outcome_log_path(logs_dir: Path, queue_name: str) -> Path:
    return logs_dir / f"queue-{queue_name}-outcomes.jsonl"
