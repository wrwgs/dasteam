# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The slow calls of the store and the daemon, one JSON line each in `$DASTEAM_HOME/logs/store-slow.jsonl`.

Every process that opens the store writes here, not the daemon alone: the one that holds the write
lock for long is seldom the one that waits for it. Only names, times and the process are recorded,
never a parameter or a command line (which may hold a token)."""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

from ..platform.metrics import thread_core_wait_s

SLOW_S = 0.5
# Above this the file becomes `.1`, replacing the one before.
MAX_BYTES = 4 << 20

_HERE = os.path.dirname(os.path.abspath(__file__)) + os.sep


class ThreadTimes:
    """The calling thread's CPU time and its wait for a core since this was made."""

    def __init__(self) -> None:
        self._cpu, self._wait = time.thread_time(), thread_core_wait_s()

    def fields(self) -> dict[str, float | None]:
        wait = thread_core_wait_s()
        return {"cpu_s": time.thread_time() - self._cpu,
                "core_wait_s": None if wait is None or self._wait is None else wait - self._wait}


def names() -> tuple[str, str]:
    """The store method that is ending its transaction, and the function that called it. Called
    from `LocalStore._tx`: above it are `contextlib`, then the frames of this package."""
    method, frame = "?", sys._getframe(2)
    while frame is not None:
        path = frame.f_code.co_filename
        if path.startswith(_HERE):
            method = frame.f_code.co_name
        elif os.path.basename(path) != "contextlib.py":
            return method, f"{frame.f_globals.get('__name__', '?')}.{frame.f_code.co_name}"
        frame = frame.f_back
    return method, "?"


def write(home: Path, ev: str, name: str, caller: str, total_s: float, **fields: Any) -> None:
    """Append one line; never fails the call it is about."""
    try:
        path = Path(home) / "logs" / "store-slow.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        line = {"t": round(time.time() - total_s, 3), "ev": ev, "name": name, "caller": caller,
                "total_s": round(total_s, 3), **{k: round(v, 3) if isinstance(v, float) else v for k, v in fields.items()},
                "pid": os.getpid(), "prog": os.path.basename(sys.argv[0] if sys.argv else "")}
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(json.dumps(line) + "\n")
            size = fh.tell()
        if size > MAX_BYTES:
            os.replace(path, path.with_suffix(".jsonl.1"))
    except Exception:
        pass
