"""The queue's event log: one JSON object per line in `<logs>/queue-<name>.jsonl`, to learn from
how the queue runs (`jq`, pandas). Each line has `t` (epoch seconds) and `ev`:

- `tick`: every dispatcher tick: CPU (budget, used by the queue, busy in total, beside the queue,
  of that protected by the kernel), memory (available, headroom, queue private usage, room under
  the queue's limit, statistical room clamped/unclamped, typical + quadrature tail commitment,
  cgroup PSI and host/cgroup memory breakdown; `mem_model`, here and per worker: what admission
  assumed of that machine's running shards, see `scheduler.mem_model_summary`), swap-out, running and waiting shards with wait
  reasons, and any aged hold with its shadow time; `delivered`: the work delivered over the
  trailing window (`window_s`, `rated_s` standard shard-seconds, `unrated_s` wall seconds of
  commands without standards, and both by worker in `by_worker`, `local` for this host; see
  `delivered.py`); `nfs`, top-level for this host and per worker: NFS client activity since the
  last sample by mount point (`platform.metrics.nfs_interval_summary`), absent without NFS ops.
- `window`: a delivered-work window closed (windows are aligned to multiples of `window_s` in
  epoch time): its `start`, `window_s`, `rated_s`, `unrated_s`, `by_worker`, and `running_mean`,
  the mean number of running shards over its ticks.
- `start`: a shard attempt started: cores declared and learned, typical/bound memory and cap,
  the command's measured mean memory (`mean_gib`, null when unknown),
  expected seconds, wait time, containment backend, and `unprofiled`: the submission noted the
  shard as a recurring command without a `profile` (see `checks.profile_hint`).
- `end`: a shard attempt ended with a receipt: state, exit code, wall and CPU seconds, mean
  cores, peak and time-averaged (`mean_gib`) memory, when the peak was reached (`peak_at_s`),
  oom_killed flag, set against what was expected and reserved; `nfs_meta_ops_s` and
  `nfs_meta_exec_ms`: the NFS metadata ops per second and their mean execute time on the run's
  host over the run (all processes there, not only the run's), absent without such ops.
- `preempt`: a running shard evicted by aggregate memory pressure (`host_floor`, `cgroup_floor`,
  `cgroup_psi`, or `cgroup_oom`) and re-queued cleanly (`requeued: true`, idempotent shards).
- `wait`: a waiting shard's reason changed (`old` -> `new`, `old` null when it starts waiting);
  logged only on a change, so a wait is attributed to its reasons afterwards.
- `prio`: a job moved to another class with `queue prio`: `job`, `who` (its submitter), `by`,
  `old`, `new`, and `approval` (`pending` while a raise to high awaits an architect). Written by
  the store as it records the change, on the host that owns the database, as the dispatcher is.
- `cancel`, `lost` (its processes are gone without a receipt), `kill` (`reason`: `cap`, the
  shard's memory cap; `host_floor`/`cgroup_floor`/`cgroup_psi` when non-idempotent or out of
  preemptions).

The series log `<logs>/queue-<name>-series.jsonl` has one line per finished shard run whose
receipt carries a series, to model how each command uses resources over its run: `t`, `job`,
`shard`, `attempt`, `worker` (null on the dispatcher's host), `who`, `key_exact`, `key_family`,
`kind`, declared `cores`, `wall_s`, `exit`, `peak_gib`, `mean_gib`, `started_at`, the `end` event's
`nfs_meta_ops_s` and `nfs_meta_exec_ms` when present, and `series`:
`interval_s` and, one value per slot of that many seconds from the start, `mem_gib` (largest
private memory sampled in the slot) and `cpu_cores` (cores used on average in the slot; the
last slot may be partial). The runner starts with 1 s slots and doubles the interval whenever
the run outgrows 240 slots (`runner.RunSeries`), so a run longer than
240 s has 120 to 240 of them.

The event log is rotated at ROTATE_BYTES, the series log at SERIES_ROTATE_BYTES (one previous
file, `.1`, is kept of each). Writing never fails a tick: an unwritable log is skipped.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

ROTATE_BYTES = 64 * 1024 * 1024
SERIES_ROTATE_BYTES = 256 * 1024 * 1024


class _JsonlLog:
    """Appends JSON lines to `path`, keeping one previous file (`.1`) past the rotation size."""

    def __init__(self, path: Path) -> None:
        self.path = path

    def _rotate_bytes(self) -> int:
        raise NotImplementedError

    def _append(self, record: dict[str, Any]) -> None:
        line = json.dumps(record, separators=(",", ":"), default=str) + "\n"
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            try:
                if self.path.stat().st_size + len(line) > self._rotate_bytes():
                    os.replace(self.path, self.path.with_name(self.path.name + ".1"))
            except FileNotFoundError:
                pass
            with self.path.open("a", encoding="utf-8") as f:
                f.write(line)
        except OSError:
            pass


class QueueEventLog(_JsonlLog):
    def __init__(self, logs_dir: Path, queue_name: str) -> None:
        super().__init__(logs_dir / f"queue-{queue_name}.jsonl")

    def _rotate_bytes(self) -> int:
        return ROTATE_BYTES

    def event(self, ev: str, t: float, **fields: Any) -> None:
        self._append({"t": round(t, 3), "ev": ev, **fields})


class QueueSeriesLog(_JsonlLog):
    def __init__(self, logs_dir: Path, queue_name: str) -> None:
        super().__init__(logs_dir / f"queue-{queue_name}-series.jsonl")

    def _rotate_bytes(self) -> int:
        return SERIES_ROTATE_BYTES

    def run(self, t: float, **fields: Any) -> None:
        """One finished run (see the module docstring for its fields)."""
        self._append({"t": round(t, 3), **fields})
