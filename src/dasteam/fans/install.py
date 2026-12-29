# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam install fans`: copy the fan service and its systemd unit to where root runs them. As an
ordinary user it changes nothing and prints what to run with sudo. It never starts the service:
that needs a config the machine's owner has read (docs/fans.md, "Install")."""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import sys
from collections.abc import Callable, Sequence
from pathlib import Path

from ..util import ServiceUnavailable, UsageError
from . import fand

PROGRAM = Path("/usr/local/sbin/dasteam-fand")
UNIT = Path("/etc/systemd/system/dasteam-fand.service")
PYTHON = "/usr/bin/python3"  # root's own; never an interpreter that a user can replace
MIN_PYTHON = (3, 11)  # tomllib
START = "sudo systemctl enable --now dasteam-fand"  # what starts the service, now and at boot

# WatchdogSec: the service reports after each control step (every 2 s), so 10 s is a hung loop.
# ExecStopPost also runs after a crash, a watchdog kill and a refused start.
UNIT_TEXT = f"""\
[Unit]
Description=dasteam fan control
Documentation=https://github.com/wrwgs/dasteam/blob/main/docs/fans.md
After=systemd-modules-load.service
ConditionPathExists={fand.DEFAULT_CONFIG}
StartLimitIntervalSec=300
StartLimitBurst=5

[Service]
Type=notify
NotifyAccess=main
ExecStart={PYTHON} -I {PROGRAM} run
ExecStopPost={PYTHON} -I {PROGRAM} release --force
WatchdogSec=10
TimeoutStopSec=10
Restart=on-failure
RestartSec=5
RestartPreventExitStatus={fand.EX_CONFIG}
RuntimeDirectory={fand.DEFAULT_STATE_DIR.name}
RuntimeDirectoryPreserve=yes
NoNewPrivileges=yes
ProtectHome=yes
ProtectSystem=full
PrivateTmp=yes
RestrictAddressFamilies=AF_UNIX

[Install]
WantedBy=multi-user.target
"""

NEXT_STEPS = [
    "then, on the machine itself:",
    "  dasteam fans probe                          # audible: finds each pwm's fan, writes the config",
    f"  sudoedit {fand.DEFAULT_CONFIG}               # read it: the floors and hot_c are the limits",
    f"  {START}",
    "after an upgrade: sudo systemctl restart dasteam-fand",
]


def unit_name(unit: str) -> str:
    """`unit` as systemd's full name; refuses what is not one."""
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9:_.@\\-]*", unit):
        raise UsageError(f"{unit!r} is not a systemd unit name")
    name = unit if unit.endswith((".service", ".timer")) else f"{unit}.service"
    if name == UNIT.name:
        raise UsageError(f"{name} is the service itself; --replaces names another unit that sets the fans")
    return name


def _run(argv: list[str]) -> str:
    res = subprocess.run(argv, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(f"{shlex.join(argv)}: {res.stderr.strip() or f'exit {res.returncode}'}")
    return res.stdout


def _write(path: Path, data: bytes, mode: int) -> None:
    """Replace `path` in one step, so that a running service never sees half a file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_bytes(data)
    tmp.chmod(mode)
    tmp.replace(path)


def install_fans(*, replaces: Sequence[str] = (), dry_run: bool = False, root: Path = Path("/"), is_root: bool | None = None,
                 run: Callable[[list[str]], str] = _run) -> list[str]:
    """Install as root; else (or with `dry_run`) say what would be done. `replaces` are the units that
    set the fans until now: they are stopped and disabled, since two writers of one fan disturb
    each other. `root` and `run` are
    parameters for the tests."""
    if not sys.platform.startswith("linux"):
        raise ServiceUnavailable("the fan service reads Linux hwmon; there is nothing to install here")
    units = [unit_name(u) for u in replaces]
    source = Path(fand.__file__).resolve()
    targets = [(PROGRAM, source.read_bytes(), 0o755), (UNIT, UNIT_TEXT.encode("utf-8"), 0o644)]
    if dry_run or not (os.geteuid() == 0 if is_root is None else is_root):
        command = Path(sys.argv[0]).resolve()
        return [
            "nothing changed; run this as the machine's owner:",
            "  " + shlex.join(["sudo", str(command), "install", "fans", *(a for u in units for a in ("--replaces", u))]),
            *([] if units else ["if a service sets the fans now, add --replaces UNIT: two writers disturb each other"]),
            "it does:",
            *(f"  stop and disable {u} (the fans stay at the duty it leaves)" for u in units),
            *(f"  write {path}" for path, _, _ in targets),
            "  systemctl daemon-reload",
            *NEXT_STEPS,
        ]
    version = run([PYTHON, "-I", "-c", "import sys; print(*sys.version_info[:2])"]).split()
    if tuple(int(x) for x in version) < MIN_PYTHON:
        raise RuntimeError(f"{PYTHON} is Python {'.'.join(version)}; the service needs "
                           f"{'.'.join(map(str, MIN_PYTHON))} or newer")
    actions = []
    for unit in units:
        run(["systemctl", "stop", unit])
        actions.append(f"stopped {unit}; the fans stay at the duty it left until dasteam-fand starts")
        try:
            run(["systemctl", "disable", unit])
            actions.append(f"disabled {unit}")
        except RuntimeError as e:  # a transient unit has no file to disable and is gone once stopped
            actions.append(f"not disabled ({e}); check that it does not start again at boot")
    for path, data, mode in targets:
        _write(root / path.relative_to("/"), data, mode)
        actions.append(f"wrote {path}")
    run(["systemctl", "daemon-reload"])
    return [*actions, *NEXT_STEPS]
