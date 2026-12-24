# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""TCP sockets this host holds towards one server port, against its ephemeral port range.

Each connection takes one local port for its (address, port) destination until it is closed, so a
host that piles them up can no longer connect there (EADDRNOTAVAIL)."""

from __future__ import annotations

import ctypes
import subprocess
import sys
from pathlib import Path

PROC_NET = (Path("/proc/net/tcp"), Path("/proc/net/tcp6"))
PROC_RANGE = Path("/proc/sys/net/ipv4/ip_local_port_range")
DEFAULT_RANGE = (49152, 65535)  # IANA's, and macOS's default
TIME_WAIT = "06"


def _darwin_sysctl_int(name: str) -> int | None:
    value, size = ctypes.c_int32(0), ctypes.c_size_t(4)
    try:
        rc = ctypes.CDLL(None).sysctlbyname(name.encode(), ctypes.byref(value), ctypes.byref(size), None, 0)
    except (AttributeError, OSError):
        return None
    return int(value.value) if rc == 0 else None


def ephemeral_ports() -> int:
    """How many local ports this host gives to outgoing connections."""
    first, last = DEFAULT_RANGE
    if sys.platform == "darwin":
        first = _darwin_sysctl_int("net.inet.ip.portrange.first") or first
        last = _darwin_sysctl_int("net.inet.ip.portrange.last") or last
    else:
        try:
            first, last = (int(x) for x in PROC_RANGE.read_text().split())
        except (OSError, ValueError):
            pass
    return abs(last - first) + 1


def parse_lsof(text: str, port: int) -> int:
    """Connections to `port` in `lsof -Fn` output; one shared by several descriptors counts once."""
    return len({line for line in text.splitlines()
                if line.startswith("n") and "->" in line and line.endswith(f":{port}")})


def parse_proc_net(text: str, port: int) -> int:
    """Connections to `port` in `/proc/net/tcp` format, TIME_WAIT left out as lsof does."""
    want, n = f":{port:04X}", 0
    for line in text.splitlines()[1:]:
        f = line.split()
        n += len(f) > 3 and f[2].endswith(want) and f[3] != TIME_WAIT
    return n


def client_sockets(port: int, *, at_least: int = 0) -> int | None:
    """This host's sockets connected to TCP `port` of any address; None when they cannot be read.

    macOS shows only the sockets of the user's own processes (`lsof`). There, a count that the
    kernel's total proves to be below `at_least` is returned as that total, without running lsof."""
    if sys.platform != "darwin":
        texts = []
        for p in PROC_NET:
            try:
                texts.append(p.read_text())
            except OSError:
                continue
        return sum(parse_proc_net(t, port) for t in texts) if texts else None
    total = _darwin_sysctl_int("net.inet.tcp.pcbcount")
    if total is not None and total < at_least:
        return total
    try:
        proc = subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-Fn"], stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, text=True, timeout=20)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return parse_lsof(proc.stdout, port)  # exit 1: none found
