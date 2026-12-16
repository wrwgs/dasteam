"""A local, boot-scoped permission to collect workload-model inputs."""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
import stat
import time

from ..platform.metrics import boot_id


def permit_path(home: Path, queue: str) -> Path:
    return home / f"queue-{queue}-workload-collection.json"


def _wall_ns() -> int:
    return time.time_ns()


def _elapsed_ns() -> int:
    # CLOCK_BOOTTIME advances through suspend. Without that clock the permit is unusable.
    if not hasattr(time, "CLOCK_BOOTTIME"):
        raise OSError("suspend-inclusive boot clock unavailable")
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def _sync_directory(path: Path) -> None:
    fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def arm(path: Path, deadline_utc_epoch: float) -> None:
    """Create one permit explicitly, before starting the dispatcher, with an absolute UTC deadline."""
    boot = boot_id()
    elapsed = _elapsed_ns()
    wall = _wall_ns()
    if (not boot or boot == "unknown" or boot.startswith("boot-")
            or not math.isfinite(deadline_utc_epoch) or not 0 < deadline_utc_epoch < 2**63 / 1e9):
        raise ValueError("collection needs a valid deadline and boot identity")
    deadline = int(deadline_utc_epoch * 1_000_000_000)
    if not wall < deadline or not 0 < elapsed + deadline - wall < 2**63:
        raise ValueError("collection deadline must be in the supported future range")
    permit = {"version": 1, "boot": boot, "deadline_ns": deadline, "elapsed_deadline_ns": elapsed + deadline - wall}
    # Exclusive creation prevents implicit renewal. Any interrupted creation fails closed.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        json.dump(permit, f)
        f.flush()
        os.fsync(f.fileno())
    _sync_directory(path)


def stop(path: Path) -> None:
    """Revoke the current permit durably."""
    path.unlink(missing_ok=True)
    _sync_directory(path)


def _read(path: Path) -> tuple[tuple[int, int, int], dict]:
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as f:
        info = os.fstat(f.fileno())
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("permit is not a regular file")
        raw = f.read(2049)
    if len(raw) > 2048:
        raise ValueError("oversized permit")
    try:
        permit = json.loads(raw)
    except RecursionError as exc:
        raise ValueError("nested collection permit") from exc
    if (not isinstance(permit, dict) or type(permit.get("version")) is not int or permit["version"] != 1
            or not isinstance(permit.get("boot"), str) or not permit["boot"] or permit["boot"] == "unknown"
            or permit["boot"].startswith("boot-")
            or any(type(permit.get(k)) is not int or not 0 < permit[k] < 2**63
                   for k in ("deadline_ns", "elapsed_deadline_ns"))):
        raise ValueError("invalid collection permit")
    return (info.st_dev, info.st_ino, info.st_ctime_ns), permit


class CollectionWindow:
    """One dispatcher can only use the permit present when it was initialized."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._initial: tuple[tuple[int, int, int], dict] | None = None
        self.closed_reason: str | None = None
        try:
            self._initial = _read(path)
            if self._initial[1]["boot"] != boot_id():
                self.closed_reason = "permit is from a different boot"
        except (OSError, ValueError):
            self.closed_reason = "missing or invalid permit"
        self.allows_start()

    def allows_start(self) -> bool:
        if self.closed_reason is not None or self._initial is None:
            return False
        try:
            if _read(self.path) != self._initial:
                self.closed_reason = "permit changed"
                return False
            permit = self._initial[1]
            if _wall_ns() < permit["deadline_ns"] and _elapsed_ns() < permit["elapsed_deadline_ns"]:
                return True
        except (OSError, ValueError, AttributeError):
            self.closed_reason = "permit or clock unavailable"
            return False
        self.closed_reason = "permit expired"
        try:
            stop(self.path)
        except OSError:
            self.closed_reason = "permit expired but durable revocation failed"
        return False
