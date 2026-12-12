"""The queue's event log: one JSON object per line in `<logs>/queue-<name>.jsonl`, to learn from
how the queue runs (`jq`, pandas). Each line has `t` (epoch seconds) and `ev`:

- `tick`: every dispatcher tick: CPU (budget, used by the queue, busy in total, beside the queue,
  of that protected by the kernel), memory (available, headroom, queue private usage, room under
  the queue's limit, statistical room clamped/unclamped, typical + quadrature tail commitment,
  cgroup PSI and host/cgroup memory breakdown; `mem_model`, here and per worker: what admission
  assumed of that machine's running shards, see `scheduler.mem_model_summary`), swap-out, running and waiting shards with wait
  reasons, and any aged hold with its shadow time.
- `start`: a shard attempt started: cores declared and learned, typical/bound memory and cap,
  the command's measured mean memory (`mean_gib`, null when unknown),
  expected seconds, wait time, containment backend.
- `end`: a shard attempt ended with a receipt: state, exit code, wall and CPU seconds, mean
  cores, peak and time-averaged (`mean_gib`) memory, when the peak was reached (`peak_at_s`),
  oom_killed flag, set against what was expected and reserved.
- `preempt`: a running shard evicted by aggregate memory pressure (`host_floor`, `cgroup_floor`,
  `cgroup_psi`, or `cgroup_oom`) and re-queued cleanly (`requeued: true`, idempotent shards).
- `wait`: a waiting shard's reason changed (`old` -> `new`, `old` null when it starts waiting);
  logged only on a change, so a wait is attributed to its reasons afterwards.
- `cancel`, `lost` (its processes are gone without a receipt), `kill` (`reason`: `cap`, the
  shard's memory cap; `host_floor`/`cgroup_floor`/`cgroup_psi` when non-idempotent or out of
  preemptions).

The file is rotated at ROTATE_BYTES (one previous file, `.1`, is kept). Writing never fails a
tick: an unwritable log is skipped.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

ROTATE_BYTES = 64 * 1024 * 1024


class QueueEventLog:
    def __init__(self, logs_dir: Path, queue_name: str) -> None:
        self.path = logs_dir / f"queue-{queue_name}.jsonl"

    def event(self, ev: str, t: float, **fields: Any) -> None:
        line = json.dumps({"t": round(t, 3), "ev": ev, **fields}, separators=(",", ":"), default=str) + "\n"
        try:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            try:
                if self.path.stat().st_size + len(line) > ROTATE_BYTES:
                    os.replace(self.path, self.path.with_name(self.path.name + ".1"))
            except FileNotFoundError:
                pass
            with self.path.open("a", encoding="utf-8") as f:
                f.write(line)
        except OSError:
            pass
