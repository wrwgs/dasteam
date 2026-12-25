# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Per-user login startup service (`dasteam install --service` / `--remove-service`).

On macOS, writes a per-user LaunchAgent plist (`~/Library/LaunchAgents/<label>.plist`) with
stdlib `plistlib` and loads it into `gui/<uid>`. On Linux, prints what a host or container start
script must run. Nothing project-specific goes into it.
"""

from __future__ import annotations

import getpass
import os
import plistlib
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

from ..config import DasteamConfig
from ..util import atomic_write_text

DEFAULT_LABEL = "com.dasteam.up"
THROTTLE_INTERVAL_S = 30
LAUNCHAGENT_LOG_NAME = "launchagent.log"


def start_command(*, managed: bool = True) -> str:
    """The command the login service runs until it succeeds."""
    return "dasteam up && dasteam managed restore --all" if managed else "dasteam up"


def launch_agent_path(home_dir: Path | None = None, *, label: str = DEFAULT_LABEL) -> Path:
    """Path of the per-user macOS LaunchAgent plist."""
    base = (home_dir or Path.home()).expanduser()
    return base / "Library" / "LaunchAgents" / f"{label}.plist"


def build_launch_agent(
    logs_dir: Path,
    *,
    label: str = DEFAULT_LABEL,
    managed: bool = True,
    throttle_interval: int = THROTTLE_INTERVAL_S,
) -> dict[str, Any]:
    """Build the macOS LaunchAgent plist dictionary (runs on any platform)."""
    log_path = str(logs_dir / LAUNCHAGENT_LOG_NAME)
    return {
        "Label": label,
        "ProgramArguments": ["/bin/zsh", "-lc", start_command(managed=managed)],
        "RunAtLoad": True,
        "KeepAlive": {"SuccessfulExit": False},
        "ThrottleInterval": int(throttle_interval),
        "AbandonProcessGroup": True,
        "StandardOutPath": log_path,
        "StandardErrorPath": log_path,
    }


def render_launch_agent(
    logs_dir: Path,
    *,
    label: str = DEFAULT_LABEL,
    managed: bool = True,
    throttle_interval: int = THROTTLE_INTERVAL_S,
) -> str:
    """Render the macOS LaunchAgent XML plist using stdlib `plistlib`."""
    payload = build_launch_agent(
        logs_dir,
        label=label,
        managed=managed,
        throttle_interval=throttle_interval,
    )
    return plistlib.dumps(payload, fmt=plistlib.FMT_XML, sort_keys=True).decode("utf-8")


DELEGATE_SUBGROUP = "main"  # DelegateSubgroup= of the worker's unit: where systemd starts its processes


def render_systemd_unit(*, user: str, queue_cmd: str) -> str:
    """The systemd unit of a queue worker on a Linux host. `Delegate=yes` gives the unit its own
    cgroup subtree with the controllers, and `DelegateSubgroup=` (systemd 254 or newer) starts the
    worker below the unit's cgroup, so that the worker can move itself into `<unit>/dasteam/ctl`,
    hand the controllers to its shards' cgroups and still let systemd restart the unit while a
    shard of the stopped worker runs (`219/CGROUP`). The worker takes ownership of the host's queue
    cgroups from its home's config (`[local] host_cgroups = true`), not from a flag. The root
    cgroup of a host, where systemd owns the hierarchy, is never set up by
    `bin/dasteam-cgroup-setup`."""
    return "\n".join([
        "[Unit]",
        "Description=dasteam queue worker",
        "After=network-online.target",
        "",
        "[Service]",
        f"User={user}",
        f"ExecStart={queue_cmd} worker --queue default",
        "Restart=always",
        "KillMode=process",
        "Delegate=yes",
        f"DelegateSubgroup={DELEGATE_SUBGROUP}",
        "",
        "[Install]",
        "WantedBy=multi-user.target",
        "",
    ])


def linux_guidance(*, managed: bool = True) -> list[str]:
    """Guidance printed on Linux where container/host start scripts start dasteam."""
    cmd = start_command(managed=managed)
    unit = render_systemd_unit(user=getpass.getuser(), queue_cmd=shutil.which("queue") or "/path/to/queue")
    return [
        "dasteam install --service writes a macOS LaunchAgent; on Linux, run this from your host or container start script:",
        f"  {cmd}",
        "In a container with cgroup v2, run `bin/dasteam-cgroup-setup` first.",
        "On a host that runs systemd, that script leaves the root cgroup alone: run the queue worker as a",
        "service in a delegated unit instead (systemd 254 or newer; written nowhere, install it yourself):",
        *(f"  {line}" if line else "" for line in unit.rstrip("\n").split("\n")),
    ]


def install_service(
    config: DasteamConfig,
    *,
    home_dir: Path | None = None,
    label: str = DEFAULT_LABEL,
    dry_run: bool = False,
) -> list[str]:
    """Install (or dry-run print) the macOS LaunchAgent, or print Linux start-script guidance."""
    managed = config.managed.get("enabled", True) is not False
    if sys.platform != "darwin":
        return linux_guidance(managed=managed)

    plist_path = launch_agent_path(home_dir, label=label)
    xml = render_launch_agent(config.logs_dir, label=label, managed=managed)
    if dry_run:
        return [xml.rstrip("\n")]

    config.logs_dir.mkdir(parents=True, exist_ok=True)
    plist_path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(plist_path, xml)

    domain = f"gui/{os.getuid()}"
    subprocess.run(
        ["launchctl", "bootout", f"{domain}/{label}"],
        capture_output=True,
        text=True,
        check=False,
    )
    res = subprocess.run(
        ["launchctl", "bootstrap", domain, str(plist_path)],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        detail = res.stderr.strip() or res.stdout.strip() or f"exit {res.returncode}"
        raise RuntimeError(f"launchctl bootstrap {domain} {plist_path} failed: {detail}")
    return [f"wrote {plist_path}", f"loaded {label} into {domain}"]


def remove_service(
    *,
    home_dir: Path | None = None,
    label: str = DEFAULT_LABEL,
    dry_run: bool = False,
) -> list[str]:
    """Unload and remove the macOS LaunchAgent, or print Linux guidance."""
    if sys.platform != "darwin":
        return [
            "dasteam install --remove-service removes a macOS LaunchAgent; on Linux, remove the start command from your host or container start script."
        ]

    plist_path = launch_agent_path(home_dir, label=label)
    target = f"gui/{os.getuid()}/{label}"
    exists = plist_path.exists() or plist_path.is_symlink()
    if dry_run:
        if exists:
            return [f"would unload {target} and remove {plist_path}"]
        return [f"service not installed ({plist_path} does not exist)"]

    subprocess.run(
        ["launchctl", "bootout", target],
        capture_output=True,
        text=True,
        check=False,
    )
    if exists:
        plist_path.unlink()
        return [f"unloaded {target}", f"removed {plist_path}"]
    return [f"service not installed ({plist_path} does not exist)"]
