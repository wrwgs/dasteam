# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Read-only, per-host plans for cache-only Lake artifacts.

This is deliberately a planner, not an applier. Lake v4.36 stores content-addressed files directly
under ``artifacts/<16-hex-hash>[.<extension>]`` and small input-to-artifact mappings under
``outputs/``. A hard link count of one identifies an artifact no tree on the same filesystem holds,
not an artifact which has ceased to be used. The conservative age floor therefore uses both mtime
and ctime and never atime: neither timestamp is a last-access time, and ctime also records a newly
added or removed hard link.

The plan records exact apparent bytes and ``st_blocks * 512`` allocation-accounted bytes. The latter
is not physical extent attribution: shared extents can make actual reclamation lower. Applying such
a plan needs the separate cross-host queue lease and live revalidation controls documented in
``docs/scratch.md``; none of those is provided here.
"""

from __future__ import annotations
from ..util import host_name

import math
import os
import re
import stat
import time
from pathlib import Path
from typing import Any

PLAN_VERSION = 1
PLAN_KIND = "lake-cache-plan"
DEFAULT_MIN_AGE_S = 24 * 3600
DEFAULT_LIMIT = 1000
GIB = 1024 ** 3
ARTIFACT_NAME = re.compile(r"[0-9a-f]{16}(?:\.[A-Za-z0-9][A-Za-z0-9_-]*)?\Z")


def _open_absolute_dir(path: Path) -> tuple[int, str]:
    """Open every component with O_NOFOLLOW; the returned descriptor names one real directory."""
    absolute = os.path.abspath(os.path.expanduser(str(path)))
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    fd = os.open(os.sep, flags)
    try:
        for part in Path(absolute).parts[1:]:
            next_fd = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = next_fd
        return fd, absolute
    except OSError as e:
        os.close(fd)
        raise ValueError(f"cannot inspect {absolute} without following symlinks: {e.strerror or e}") from None
    except Exception:
        os.close(fd)
        raise


def _record(name: str, st: os.stat_result) -> dict[str, Any]:
    allocated = int(getattr(st, "st_blocks", 0)) * 512
    return {
        "name": name,
        "path": "artifacts/" + name,
        "device": int(st.st_dev),
        "inode": int(st.st_ino),
        "nlink": int(st.st_nlink),
        "apparent_bytes": int(st.st_size),
        "allocated_bytes": allocated,
        "mtime_ns": int(st.st_mtime_ns),
        "ctime_ns": int(st.st_ctime_ns),
    }


def make_plan(cache_dir: str | Path, *, min_age_s: float = DEFAULT_MIN_AGE_S,
              limit: int = DEFAULT_LIMIT, now: float | None = None,
              host: str | None = None) -> dict[str, Any]:
    """Plan only: inspect one cache's direct artifact entries without changing any of them.

    ``limit`` caps how many of the eligible entries are listed as planned, oldest by
    ``max(mtime, ctime)`` first. Eligible entries beyond it remain visible as exclusions, so a limit
    cannot silently turn into a request to delete everything. A zero-eligible plan has zero totals;
    it is never a special case which drops the other accounting.
    """
    min_age_s = float(min_age_s)
    if not math.isfinite(min_age_s) or min_age_s < 0:
        raise ValueError("minimum age must be a finite nonnegative number of seconds")
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError("plan limit must be a positive number of files")
    now = time.time() if now is None else float(now)
    if not math.isfinite(now):
        raise ValueError("plan time must be finite")
    host = host or host_name().split(".", 1)[0]

    cache_fd, absolute = _open_absolute_dir(Path(cache_dir))
    try:
        cache_st = os.fstat(cache_fd)
        try:
            artifacts_fd = os.open("artifacts", os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                                   dir_fd=cache_fd)
        except OSError as e:
            raise ValueError(f"cannot inspect {absolute}/artifacts without following symlinks: "
                             f"{e.strerror or e}") from None
        try:
            artifacts_st = os.fstat(artifacts_fd)
            if artifacts_st.st_dev != cache_st.st_dev:
                raise ValueError("cache artifacts directory is on another device")
            candidates: list[tuple[int, str, dict[str, Any]]] = []
            excluded: list[dict[str, Any]] = []
            artifact_files = 0
            scanned = 0
            min_age_ns = int(min_age_s * 1_000_000_000)
            now_ns = int(now * 1_000_000_000)
            with os.scandir(artifacts_fd) as entries:
                for entry in entries:
                    scanned += 1
                    try:
                        st = entry.stat(follow_symlinks=False)
                    except OSError as e:
                        raise ValueError(f"cannot inspect cache entry {entry.name!r}: "
                                         f"{e.strerror or e}") from None
                    record = _record(entry.name, st)
                    if not stat.S_ISREG(st.st_mode):
                        excluded.append({**record, "reason": "not a regular file (symlinks and directories stay)"})
                        continue
                    if ARTIFACT_NAME.fullmatch(entry.name) is None:
                        excluded.append({**record, "reason": "not a Lake artifact name"})
                        continue
                    artifact_files += 1
                    if st.st_nlink != 1:
                        excluded.append({**record, "reason": f"link count {st.st_nlink} is not 1"})
                        continue
                    newest = max(st.st_mtime_ns, st.st_ctime_ns)
                    if now_ns - newest < min_age_ns:
                        excluded.append({
                            **record,
                            "reason": (f"younger than {min_age_s:g}s minimum mtime/ctime age "
                                       f"(mtime_ns={st.st_mtime_ns}, ctime_ns={st.st_ctime_ns})"),
                        })
                        continue
                    candidates.append((newest, entry.name, record))
        finally:
            os.close(artifacts_fd)
    finally:
        os.close(cache_fd)

    candidates.sort(key=lambda c: (c[0], c[1]))
    items = [record for _newest, _name, record in candidates[:limit]]
    for _newest, _name, record in candidates[limit:]:
        excluded.append({**record, "reason": f"plan limit {limit} reached"})
    excluded.sort(key=lambda e: e["name"])
    eligible_apparent = sum(c[2]["apparent_bytes"] for c in candidates)
    eligible_allocated = sum(c[2]["allocated_bytes"] for c in candidates)
    planned_apparent = sum(i["apparent_bytes"] for i in items)
    planned_allocated = sum(i["allocated_bytes"] for i in items)
    totals = {
        "scanned_entries": scanned,
        "artifact_files": artifact_files,
        "eligible": len(candidates),
        "eligible_apparent_bytes": eligible_apparent,
        "eligible_allocated_bytes": eligible_allocated,
        "planned": len(items),
        "planned_apparent_bytes": planned_apparent,
        "planned_allocated_bytes": planned_allocated,
        "linked": sum(1 for e in excluded if e["reason"].startswith("link count")),
        "young": sum(1 for e in excluded if e["reason"].startswith("younger than")),
        "other_excluded": sum(1 for e in excluded
                              if not e["reason"].startswith(("link count", "younger than", "plan limit"))),
        "over_limit": len(candidates) - len(items),
    }
    return {
        "version": PLAN_VERSION,
        "kind": PLAN_KIND,
        "apply": None,
        "caller": None,
        "host": host,
        "cache": absolute,
        "created_at": now,
        "min_age_s": min_age_s,
        "limit": limit,
        "artifacts": {"device": int(artifacts_st.st_dev), "inode": int(artifacts_st.st_ino)},
        "items": items,
        "excluded": excluded,
        "totals": totals,
    }


def with_caller(plan: dict[str, Any], caller: str) -> dict[str, Any]:
    """Bind a reviewable plan to its writer, as the other scratch plan commands do."""
    return {**plan, "caller": caller}


def render_plan(plan: dict[str, Any]) -> str:
    """A compact human summary; the JSON remains the complete per-entry dry run."""
    totals = plan["totals"]
    lines = [
        f"Lake cache {plan['cache']} on {plan['host']}: dry run, plan only (no apply).",
        (f"Selected {totals['planned']} of {totals['eligible']} eligible cache-only artifacts: "
         f"{totals['planned_apparent_bytes']} apparent bytes; "
         f"{totals['planned_allocated_bytes']} allocated bytes (st_blocks * 512)."),
        (f"Minimum mtime+ctime age {plan['min_age_s']:g}s; limit {plan['limit']} files. "
         f"Excluded: {totals['linked']} linked, {totals['young']} young, "
         f"{totals['other_excluded']} other, {totals['over_limit']} over the limit."),
        "Allocated bytes are accounting totals, not guaranteed physical reclamation of shared extents.",
    ]
    return "\n".join(lines)
