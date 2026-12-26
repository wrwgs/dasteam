# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""What a scratch tree holds on disk, for the monitor's alert about trees that outlived their
owner. The alert is about the disk a forgotten tree holds, so a tree is a finding by its size: one
under `FLOOR_BYTES` (the notes, probes and seed metadata left when its checkouts were removed) is
only counted among the small remains.

Size is `du -sx`: the allocated blocks of every inode once, without following links or entering
another filesystem (the report's `apparent`). What cannot be read is not counted.

Cost: one lstat per entry of the measured trees. `Sizes` measures on a thread of its own, so the
monitor's check never waits for a walk, and measures a tree again only every `MEASURE_EVERY_S`."""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable, Iterable
from pathlib import Path

# Below a source checkout without build output (about 70 MiB and up on our hosts), above what is
# left of a tree whose checkouts were removed (a few MiB).
FLOOR_BYTES = 64 << 20
MEASURE_EVERY_S = 1800.0


def tree_size(path: Path) -> int:
    """The bytes allocated on `path`'s filesystem by the entries at and below it."""
    try:
        top = os.lstat(path)
    except OSError:
        return 0
    total = top.st_blocks * 512
    linked: set[int] = set()
    stack = [str(path)]
    while stack:
        try:
            with os.scandir(stack.pop()) as it:
                for e in it:
                    try:
                        st = e.stat(follow_symlinks=False)
                        is_dir = e.is_dir(follow_symlinks=False)
                    except OSError:
                        continue
                    if st.st_dev != top.st_dev:
                        continue
                    if is_dir:
                        stack.append(e.path)
                    elif st.st_nlink > 1:
                        if st.st_ino in linked:
                            continue
                        linked.add(st.st_ino)
                    total += st.st_blocks * 512
        except OSError:
            continue
    return total


class Sizes:
    """The sizes of trees under `root`. Its owner calls `poll(trees)` from its loop: that returns
    the sizes known so far and starts measuring the trees that are new or due again, unless a run
    is still going. A run's sizes appear together, so its trees make one alert, not one each."""

    def __init__(self, root: Path, *, every_s: float = MEASURE_EVERY_S) -> None:
        self.root = root
        self.every_s = float(every_s)
        self.clock: Callable[[], float] = time.monotonic
        self._known: dict[str, tuple[float, int]] = {}  # tree -> (measured at, bytes)
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()

    def poll(self, trees: Iterable[str]) -> dict[str, int]:
        wanted = set(trees)
        now = self.clock()
        running = self._thread is not None and self._thread.is_alive()
        with self._lock:
            self._known = {t: k for t, k in self._known.items() if t in wanted}
            known = dict(self._known)
        due = sorted(t for t in wanted if t not in known or now - known[t][0] >= self.every_s)
        if due and not running:
            self._thread = threading.Thread(target=self._run, args=(due, now), name="scratch-sizes", daemon=True)
            self._thread.start()
        return {t: size for t, (_, size) in known.items()}

    def _run(self, trees: list[str], now: float) -> None:
        measured = {t: (now, tree_size(self.root / t)) for t in trees}
        with self._lock:
            self._known.update(measured)

    def join(self, timeout: float | None = None) -> None:
        """Wait for a running measurement (tests)."""
        if self._thread is not None:
            self._thread.join(timeout)
