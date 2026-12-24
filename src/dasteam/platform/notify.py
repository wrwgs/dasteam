# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Best-effort local owner notifications when the mailbox store itself cannot be reached.

Uses built-in OS tools only (`/usr/bin/osascript` on macOS, `notify-send` on Linux desktops)
with safe argv passing (never shell-interpolated). Strictly fail-open: headless servers,
containers without a desktop session, or notification errors return False quietly.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Mapping
from pathlib import Path

from ..util import flatten_one_line

OSASCRIPT = "/usr/bin/osascript"
LINUX_DESKTOP_VARS = ("DISPLAY", "WAYLAND_DISPLAY", "DBUS_SESSION_BUS_ADDRESS")


def notification_command(
    title: str,
    body: str,
    *,
    platform: str | None = None,
    env: Mapping[str, str] | None = None,
    which: Callable[[str], str | None] = shutil.which,
    exists: Callable[[str], bool] | None = None,
) -> list[str] | None:
    """Return the OS notification argv for `(title, body)`, or None when unavailable."""
    plat = sys.platform if platform is None else platform
    environ = os.environ if env is None else env
    clean_title = flatten_one_line(title, max_len=120) or "DasTeam"
    clean_body = flatten_one_line(body, max_len=300)
    if not clean_body:
        return None
    if plat == "darwin":
        is_file = (lambda p: Path(p).is_file()) if exists is None else exists
        if not is_file(OSASCRIPT):
            return None
        # Pass strings via `on run argv` after `--` so arbitrary error text cannot inject AppleScript.
        return [
            OSASCRIPT,
            "-e", "on run argv",
            "-e", "display notification (item 1 of argv) with title (item 2 of argv)",
            "-e", "end run",
            "--",
            clean_body,
            clean_title,
        ]
    if plat.startswith("linux"):
        if not any(environ.get(var) for var in LINUX_DESKTOP_VARS):
            return None
        binary = which("notify-send")
        if not binary:
            return None
        return [binary, "-u", "critical", "--", clean_title, clean_body]
    return None


def notify_owner(title: str, body: str, *, timeout_s: float = 5.0) -> bool:
    """Deliver a best-effort local OS notification to the owner; returns True on exit 0."""
    argv = notification_command(title, body)
    if not argv:
        return False
    try:
        res = subprocess.run(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=timeout_s,
            check=False,
        )
        return res.returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False
