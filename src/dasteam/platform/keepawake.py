# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Prevent system sleep while a daemon runs on macOS (`/usr/bin/caffeinate -i -s -w <pid>`).

No-op on other platforms and when disabled (`[machine] keep_awake = false`). Stdlib only.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from typing import Any

from . import process

CAFFEINATE = "/usr/bin/caffeinate"


def command(pid: int | None = None) -> list[str]:
    """The macOS keep-awake command line bound to `pid` (default: this process)."""
    return [CAFFEINATE, "-i", "-s", "-w", str(os.getpid() if pid is None else pid)]


class KeepAwake:
    """Context manager holding a macOS sleep assertion for this process until exit."""

    def __init__(self, *, enabled: bool = True, pid: int | None = None) -> None:
        self.enabled = enabled
        self.pid = os.getpid() if pid is None else pid
        self._proc: subprocess.Popen[Any] | None = None

    @property
    def active(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    @property
    def helper_pid(self) -> int | None:
        return self._proc.pid if self.active and self._proc is not None else None

    def start(self) -> bool:
        """Start `/usr/bin/caffeinate` on macOS when enabled; no-op elsewhere."""
        if not self.enabled or sys.platform != "darwin" or self._proc is not None:
            return self.active
        if not Path(CAFFEINATE).is_file():
            return False
        try:
            self._proc = subprocess.Popen(
                command(self.pid),
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
            )
        except OSError:
            self._proc = None
            return False
        return True

    def stop(self) -> None:
        proc, self._proc = self._proc, None
        if proc is None:
            return
        if proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3.0)
            except OSError:
                pass
        else:
            proc.wait()

    def __enter__(self) -> KeepAwake:
        self.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self.stop()


def active_pid(pid: int) -> int | None:
    """The pid of a live `caffeinate` child holding keep-awake for `pid` on macOS, else None."""
    if sys.platform != "darwin":
        return None
    for cpid, name in process.children(pid):
        if name == "caffeinate":
            return cpid
    return None
