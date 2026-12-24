# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""One instance of a daemon per `$DASTEAM_HOME`: an exclusive `flock` on a lock file there.

The lock file also names its holder (host, pid, command, the commit of its code) so that `dasteam up` can say where
a daemon runs and stop it. A lock held on a shared volume excludes daemons in every container
of the same machine; the kernel releases it when its holder exits, however it exits.
"""

from __future__ import annotations
from ..util import code_commit, host_name

import fcntl
import json
import os
import sys
import time
from pathlib import Path
from typing import IO, Any


class AlreadyRunning(RuntimeError):
    def __init__(self, path: Path, holder: dict[str, Any] | None) -> None:
        self.path = path
        self.holder = holder
        where = f" (pid {holder.get('pid')} on {holder.get('host')})" if holder else ""
        super().__init__(f"already running{where}: {path.name} is locked")


def acquire(path: Path) -> IO[str]:
    """Lock `path` and record this process as its holder; keep the returned file open."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fh = path.open("a+", encoding="utf-8")
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        fh.close()
        raise AlreadyRunning(path, read_holder(path)) from None
    fh.seek(0)
    fh.truncate()
    fh.write(json.dumps({"host": host_name(), "pid": os.getpid(), "started": time.time(), "cmd": sys.argv,
                         "commit": code_commit()}))
    fh.flush()
    return fh


def release(fh: IO[str] | None) -> None:
    if fh is None:
        return
    try:
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    finally:
        fh.close()


def read_holder(path: Path) -> dict[str, Any] | None:
    try:
        data = json.loads(path.read_text(encoding="utf-8") or "null")
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


def holder(path: Path) -> dict[str, Any] | None:
    """The holder of the lock on `path`, or None when no daemon holds it."""
    if not path.exists():
        return None
    with path.open("a+", encoding="utf-8") as fh:
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return read_holder(path) or {}
        fcntl.flock(fh.fileno(), fcntl.LOCK_UN)
    return None
