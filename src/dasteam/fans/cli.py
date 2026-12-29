# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam fans`: talk to this machine's fan service over its socket (docs/fans.md)."""

from __future__ import annotations

import argparse
import grp
import json
import os
import shlex
import socket
import subprocess
import time
from pathlib import Path
from typing import Any

from ..util import ServiceUnavailable, UsageError, parse_duration
from . import fand
from .install import PROGRAM, PYTHON

TIMEOUT_S = 5.0


def add_parser(sub: Any) -> None:
    p = sub.add_parser("fans", help="monitor and control this machine's fans (needs the dasteam-fand service)")
    p.add_argument("--socket", type=Path, default=fand.DEFAULT_SOCKET, help=f"default: {fand.DEFAULT_SOCKET}")
    cmds = p.add_subparsers(dest="fans_cmd", required=True)
    cmds.add_parser("status", help="temperature, duty and speed of each fan, profile and alerts")
    pp = cmds.add_parser("profile", help="switch the profile until the service restarts")
    pp.add_argument("name", help="quiet, balanced, cool, one of the config's, or firmware (the board's control)")
    pc = cmds.add_parser("curve", help="replace a profile's points until the service restarts")
    pc.add_argument("profile")
    pc.add_argument("points", nargs="+", metavar="C:DUTY", help="for example 45:35 65:40 80:55 87:100")
    ph = cmds.add_parser("hold", help="keep one fan at a duty for a time, then return to the curve")
    ph.add_argument("channel")
    ph.add_argument("duty", type=float, help="percent")
    ph.add_argument("time", help="for example 90s or 5m; 0 ends a hold")
    cmds.add_parser("probe", help="find each pwm's fan by changing fan speeds (AUDIBLE; asks for sudo)")


def request(path: Path, message: dict[str, Any]) -> dict[str, Any]:
    """Send one request and return the answer. A refusal by the service is a `UsageError`."""
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(TIMEOUT_S)
            s.connect(str(path))
            s.sendall(json.dumps(message).encode("utf-8") + b"\n")
            with s.makefile("rb") as f:
                line = f.readline()
    except (FileNotFoundError, ConnectionRefusedError):
        raise ServiceUnavailable(f"no fan service at {path} (docs/fans.md)") from None
    except PermissionError:
        raise ServiceUnavailable(f"{path}: only root and the group in the service's config may use it") from None
    except OSError as e:
        raise ServiceUnavailable(f"{path}: {e}") from None
    try:
        answer = json.loads(line)
    except ValueError:
        raise ServiceUnavailable(f"{path}: the fan service gave no answer") from None
    if not answer.pop("ok", False):
        raise UsageError(str(answer.get("error", "refused")))
    return answer


def parse_points_args(items: list[str]) -> list[list[float]]:
    out = []
    for item in items:
        temp, sep, duty = item.partition(":")
        try:
            if not sep:
                raise ValueError
            out.append([float(temp), float(duty)])
        except ValueError:
            raise UsageError(f"{item!r} is not a point; write temperature:duty, for example 65:40") from None
    return out


def _value(value: Any, unit: str) -> str:
    return "-" if value is None else f"{value:g}{unit}"


def render_status(st: dict[str, Any], now: float) -> str:
    temp = st["temperature"]
    head = f"profile {st['profile']}" if st["mode"] == "control" else "monitoring only"
    lines = [f"{head}  {temp['source']} {_value(temp['raw'], ' C')} (30 s mean {_value(temp['smoothed'], ' C')}, "
             f"full speed at {st['limits']['hot_c']:g} C)"]
    for ch in st["channels"]:
        mode = ch["mode"]
        if ch["hold_s"] is not None:  # not in effect before the next control step, or under a safety rule
            mode = f"{'' if mode == 'hold' else mode + ', '}hold {ch['hold_s']}s left"
        lines.append(f"  {ch['name']:<16} {_value(ch['duty'], ' %'):>7} {_value(ch['rpm'], ' rpm'):>9}  {mode}"
                     + (f"  floor {ch['floor']:g} %" if ch["floor"] is not None else ""))
    for a in st["alerts"]:
        lines.append(f"  ALERT {a['kind']}{' ' + a['channel'] if a['channel'] else ''}: {a['detail']}")
    ev = st["last_event"]
    if ev:
        where = f" {ev['channel']}" if ev["channel"] else ""
        lines.append(f"last safety event {max(0, now - ev['t']) / 60:.0f} min ago: {ev['kind']}{where}: {ev['detail']}")
    return "\n".join(lines)


def probe_command(program: Path = PROGRAM) -> list[str]:
    """The installed copy, run by root: never this checkout's code, which other users may change."""
    if not program.is_file():
        raise UsageError("the fan service is not installed here: `dasteam install fans` says how")
    argv = [PYTHON, "-I", str(program), "probe", "--group", grp.getgrgid(os.getgid()).gr_name]
    return argv if os.geteuid() == 0 else ["sudo", *argv]


def run(args: argparse.Namespace) -> int:
    cmd = args.fans_cmd
    if cmd == "probe":
        argv = probe_command()
        print(f"running {shlex.join(argv)}", flush=True)
        return subprocess.run(argv, check=False).returncode
    if cmd == "status":
        message: dict[str, Any] = {"cmd": "status"}
    elif cmd == "profile":
        message = {"cmd": "profile", "name": args.name}
    elif cmd == "curve":
        message = {"cmd": "curve", "profile": args.profile, "points": parse_points_args(args.points)}
    else:
        message = {"cmd": "hold", "channel": args.channel, "duty": args.duty, "seconds": parse_duration(args.time)}
    answer = request(args.socket, message)
    if args.json:
        print(json.dumps(answer, indent=2))
    elif cmd == "status":
        print(render_status(answer, time.time()))
    elif cmd == "profile":
        print(f"profile {answer['profile']}")
    elif cmd == "curve":
        print(f"curve {answer['profile']}: " + " ".join(f"{t:g}:{d:g}" for t, d in answer["points"]))
    elif answer["seconds"]:
        print(f"{answer['channel']}: {answer['duty']:g} % for {answer['seconds']:g} s")
    else:
        print(f"{answer['channel']}: back to the curve")
    return 0
