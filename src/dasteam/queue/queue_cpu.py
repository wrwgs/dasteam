# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The queue's own CPU over the interval of the host's CPU sample.

The CPU left to the queue is what the host's measured busy CPU leaves after the queue's own
(`outside = host busy - queue - protected`). Both must cover the same interval: a shard that ran
and ended between two samples is in the host's figure, so it must be in the queue's as well, or
every burst of finishes is booked as outside load and the queue throttles itself. A sum of the
running shards' rates misses exactly those shards.
"""

from __future__ import annotations

from typing import Callable


class QueueCpuMeter:
    """Cores the queue's shards used between two host samples, ended shards included.

    Where the containment backend accounts all the queue's shards together (cgroup v2: the
    queue's cgroup, which keeps the usage of shard cgroups removed since), its cumulative figure
    is read right after the host sample (`sample`), so both cover the same interval. Elsewhere
    the tick adds what each shard used since it was last seen (`add`), and for a shard that
    ended the rest its receipt reports; the sum is complete once the tick has seen every shard,
    a roughly constant while after its host sample, so it covers an interval of the same length
    shifted by that while. It misses the CPU a shard killed without a receipt used after it was
    last seen.
    """

    def __init__(self, read_total_s: Callable[[], float | None]) -> None:
        self._read_total_s = read_total_s
        self._seen_s = 0.0  # CPU seconds added from per-shard observations, cumulative
        self._cur: tuple[float, float | None] | None = None  # (time, kernel total) at this tick's sample
        self._prev: tuple[float, float | None, float] | None = None  # (time, kernel total, seen) at the last

    def sample(self, t: float) -> None:
        """Note the host CPU sample just taken at monotonic time `t`."""
        self._cur = (t, self._read_total_s())

    def add(self, cpu_s: float) -> None:
        """Count CPU seconds a shard used since it was last counted."""
        self._seen_s += max(0.0, cpu_s)

    def busy_cores(self) -> float | None:
        """Cores the queue used since the previous sample, once per tick after every shard was
        counted; None before there are two samples."""
        if self._cur is None:
            return None
        t, total = self._cur
        prev, self._prev = self._prev, (t, total, self._seen_s)
        if prev is None or t <= prev[0]:
            return None
        if total is not None and prev[1] is not None:
            used = total - prev[1]
        else:
            used = self._seen_s - prev[2]
        return max(0.0, used / (t - prev[0]))
