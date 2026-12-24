# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Pruning of a Lake artifact cache (`LAKE_CACHE_DIR`) under a size cap.

Layout (Lake v4.36, `Lake/Config/Cache.lean`): `artifacts/<content hash>.<ext>`, the built
files, and `outputs/<scope>/<input hash>.json`, which names the artifacts an input produced.
With `LAKE_RESTORE_ARTIFACTS=true` (both hosts' setting) a build hard-links each artifact it uses
into its tree (`restoreArtifact`; it copies only across filesystems), and caches a new binary
artifact by hard-linking its tree file into `artifacts/` (`Cache.saveArtifact`). So an artifact a
tree on the cache's filesystem uses has a link count of 2 or more, and one with link count 1 is
used by no tree.

Rule (`prune`). One walk of `artifacts/` sums the size of its regular files. While the sum is over
the cap, the files with link count 1 that were last used at least `MIN_AGE_S` ago are removed,
least recently used first, and each is logged. Last use is the latest of atime, mtime and ctime
(the mirror's rule): a build that links, releases or caches an entry changes its ctime, while its
mtime stays the time it was first built, so by mtime alone the entries every build reuses would go
first. Entries in use are never removed; when the rest cannot bring the cache under the cap the
result says so (`over`), and its owner raises one alert until the cap is met again.

Only artifacts are removed. A mapping in `outputs/` whose artifact is gone costs one rebuild:
`getArtifactsUsingCache?` catches the failure of `resolveArtifact` ("artifact not found in
cache") and the module is built, and the rebuild writes the mapping again (`writeOutputs`,
`overwrite := true`). The mappings themselves are small (14 MB beside 435 GB of artifacts).

Race. Lake checks an artifact (`resolveArtifact`: its mtime; `saveArtifact`: that it exists) and
then links or chmods it, without a lock. A removal between the two fails that one target's build
(the copy fallback of `restoreArtifact` misses too); building again rebuilds it. The pruner lstats
each entry again just before removing it and skips it if its link count, inode or ctime changed
since the walk, and the minimum age keeps every entry a build wrote, linked or released in the
last hour. What remains is an entry unused for an hour that a build checks in the microseconds
before the pruner removes it.

Cost: one walk of `artifacts/` per run (about 23k entries at the default cap: a directory scan
and one lstat each), one sort of the removable entries, and one lstat and unlink per removed
entry. `CachePruner` runs it every `PRUNE_EVERY_S` on a thread of its own, so the loop that owns
it (the monitor's check, the worker's heartbeat) never waits for a walk.
"""

from __future__ import annotations

import os
import stat
import sys
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

PRUNE_EVERY_S = 600.0
DEFAULT_CAP_GIB = 200.0
MIN_AGE_S = 3600.0
GIB = 1024 ** 3
LOG_ROTATE_BYTES = 16 * 1024 * 1024  # the removal log keeps one older generation (`.1`)
ALERT_KIND = "lake_cache_over_cap"


@dataclass
class PruneResult:
    """One run on one cache: its size after the run (bytes), the cap, what was removed, and why
    the rest stayed. `error`: why the run could not look at the cache (nothing was removed)."""

    cache: str
    cap: int
    size: int = 0
    removed: int = 0
    freed: int = 0
    linked: int = 0  # bytes of entries a tree links
    young: int = 0  # bytes of unlinked entries used within MIN_AGE_S
    error: str | None = None
    failures: list[str] = field(default_factory=list)  # entries that could not be removed

    @property
    def over(self) -> bool:
        return self.error is None and self.size > self.cap

    def summary(self) -> str:
        if self.error is not None:
            return f"Lake cache {self.cache}: not pruned: {self.error}"
        s = (f"Lake cache {self.cache}: {_gib(self.size)} (cap {_gib(self.cap)}); removed {self.removed} "
             f"entries, {_gib(self.freed)}")
        if self.over:
            s += (f"; still over the cap: {_gib(self.linked)} linked by trees, {_gib(self.young)} used in the "
                  f"last {MIN_AGE_S / 60:.0f} min")
        if self.failures:
            s += f"; {len(self.failures)} could not be removed ({self.failures[0]})"
        return s


def _gib(n: int) -> str:
    return f"{n / GIB:.1f} GiB"


def _last_use(st: os.stat_result) -> float:
    return max(st.st_atime, st.st_mtime, st.st_ctime)


def prune(cache_dir: str | Path, cap_bytes: int, *, min_age_s: float = MIN_AGE_S,
          now: float | None = None, log: Callable[[str], None] | None = None) -> PruneResult:
    """Bring the artifacts of the Lake cache `cache_dir` under `cap_bytes` (module docstring,
    Rule). `log` receives one line per removed entry. Never raises for the cache's own state: a
    missing directory or one it cannot read is the result's `error`, an entry it cannot remove
    one of its `failures`."""
    cache = os.path.abspath(str(cache_dir))
    res = PruneResult(cache=cache, cap=int(cap_bytes))
    if not os.path.isdir(cache):
        res.error = "no such directory" if not os.path.lexists(cache) else "not a directory"
        return res
    now = time.time() if now is None else now
    walk_errors: list[OSError] = []
    candidates: list[tuple[float, str, int, int, int]] = []  # (last use, path, size, ino, ctime_ns)
    for dirpath, _, filenames in os.walk(os.path.join(cache, "artifacts"), onerror=walk_errors.append):
        for name in filenames:
            p = os.path.join(dirpath, name)
            try:
                st = os.lstat(p)
            except FileNotFoundError:
                continue
            except OSError as e:
                walk_errors.append(e)
                continue
            if not stat.S_ISREG(st.st_mode):
                continue
            res.size += st.st_size
            if st.st_nlink != 1:
                res.linked += st.st_size
            elif now - _last_use(st) < min_age_s:
                res.young += st.st_size
            else:
                candidates.append((_last_use(st), p, st.st_size, st.st_ino, st.st_ctime_ns))
    # `artifacts/` missing is an empty cache (Lake creates it with its first entry); anything
    # else the walk could not read leaves the size unknown, so nothing is removed.
    unread = [e for e in walk_errors if not (isinstance(e, FileNotFoundError) and e.filename == os.path.join(cache, "artifacts"))]
    if unread:
        res.error = f"cannot read {unread[0].filename}: {unread[0].strerror or unread[0]}"
        return res
    if res.size <= res.cap:
        return res
    candidates.sort()
    for last, p, size, ino, ctime_ns in candidates:
        if res.size <= res.cap:
            break
        try:
            st = os.lstat(p)
            if st.st_ino == ino and st.st_nlink == 1 and st.st_ctime_ns == ctime_ns:
                os.unlink(p)
        except FileNotFoundError:
            res.size -= size  # removed by someone else
            continue
        except OSError as e:
            res.failures.append(f"{p}: {e.strerror or e}")
            continue
        if st.st_ino != ino or st.st_nlink != 1 or st.st_ctime_ns != ctime_ns:
            # Linked, replaced or touched since the walk: in use now.
            if st.st_nlink != 1:
                res.linked += size
            else:
                res.young += size
            continue
        res.size -= size
        res.removed += 1
        res.freed += size
        if log is not None:
            log(f"{p} {size} last-used {time.strftime('%Y-%m-%dT%H:%M:%S%z', time.localtime(last))}")
    return res


class CachePruner:
    """Prunes the caches `dirs` under `cap_bytes` every `PRUNE_EVERY_S` on a thread of its own.
    Its owner calls `poll()` from its loop: that starts a run when one is due and none is running,
    and returns the results of a run that finished since the last call (once). Removed entries are
    appended to `log_path` (one line each); a run's summary goes to stderr when it removed
    something or its outcome changed."""

    def __init__(self, dirs: list[str], cap_bytes: int, *, log_path: Path | None = None,
                 every_s: float = PRUNE_EVERY_S, min_age_s: float = MIN_AGE_S, name: str = "dasteam") -> None:
        self.dirs = [os.path.abspath(os.path.expanduser(str(d))) for d in dirs]
        self.cap_bytes = int(cap_bytes)
        self.log_path = log_path
        self.every_s = float(every_s)
        self.min_age_s = float(min_age_s)
        self.name = name
        self.clock: Callable[[], float] = time.time
        self._next_at = 0.0
        self._thread: threading.Thread | None = None
        self._done: list[PruneResult] | None = None
        self._lock = threading.Lock()
        self._last_outcome: dict[str, str] = {}

    def poll(self) -> list[PruneResult]:
        with self._lock:
            done, self._done = self._done, None
        running = self._thread is not None and self._thread.is_alive()
        now = self.clock()
        if self.dirs and not running and now >= self._next_at:
            self._next_at = now + self.every_s
            self._thread = threading.Thread(target=self._run, args=(now,), name=f"cache-prune-{self.name}",
                                            daemon=True)
            self._thread.start()
        return done or []

    def join(self, timeout: float | None = None) -> None:
        """Wait for a running pass (tests and shutdown)."""
        t = self._thread
        if t is not None:
            t.join(timeout)

    def _run(self, now: float) -> None:
        results: list[PruneResult] = []
        for d in self.dirs:
            try:
                r = prune(d, self.cap_bytes, min_age_s=self.min_age_s, now=now, log=self._log)
            except Exception as e:  # a pruning failure never stops its owner's loop
                r = PruneResult(cache=d, cap=self.cap_bytes, error=f"{type(e).__name__}: {e}")
            outcome = "error" if r.error else ("over" if r.over else "ok")
            if r.removed or r.failures or self._last_outcome.get(d) != outcome:
                print(f"{self.name}: {r.summary()}", file=sys.stderr, flush=True)
            self._last_outcome[d] = outcome
            results.append(r)
        with self._lock:
            self._done = results

    def _log(self, line: str) -> None:
        if self.log_path is None:
            return
        try:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                if self.log_path.stat().st_size > LOG_ROTATE_BYTES:
                    os.replace(self.log_path, self.log_path.with_name(self.log_path.name + ".1"))
            except FileNotFoundError:
                pass
            with self.log_path.open("a", encoding="utf-8") as fh:
                fh.write(f"{time.strftime('%Y-%m-%dT%H:%M:%S%z')} removed {line}\n")
        except OSError as e:
            print(f"{self.name}: cannot write {self.log_path}: {e}", file=sys.stderr, flush=True)


def alert_detail(r: PruneResult, where: str) -> str:
    return (f"{r.summary()}. The remaining entries are in use{where}: remove trees no longer needed "
            f"or raise the cap.")
