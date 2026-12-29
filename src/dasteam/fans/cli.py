# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam fans`: talk to this machine's fan service over its socket (`run`), or, with `--host`, read
and set or withdraw another machine's setting through the store and its worker (`run_host`); docs/fans.md.
`clear` always goes through the store, here without `--host` for this machine's name."""

from __future__ import annotations

import argparse
import grp
import json
import os
import shlex
import subprocess
import time
from pathlib import Path
from typing import Any

from ..util import NotFound, ServiceUnavailable, UsageError, fmt_age, parse_duration
from .client import SOCKET_ENV, default_socket, format_points, request
from .install import PROGRAM, PYTHON, START

STALE_S = 30.0  # a worker that has not reported for this long is offline (`queue.worker.WORKER_STALE_S`)


def add_parser(sub: Any) -> None:
    p = sub.add_parser("fans", help="monitor and control a machine's fans (needs the dasteam-fand service there)")
    p.add_argument("--socket", type=Path, default=default_socket(), help=f"default: ${SOCKET_ENV}, else %(default)s")
    p.add_argument("--host", metavar="H", help="another machine: status as its worker reports it; profile and "
                   "curve are written to the store, and its worker applies them (and again after a restart there)")
    cmds = p.add_subparsers(dest="fans_cmd", required=True)
    cmds.add_parser("status", help="temperature, duty and speed of each fan, profile and alerts")
    pp = cmds.add_parser("profile", help="switch the profile: here until the service restarts, with --host for good")
    pp.add_argument("name", help="quiet, balanced, cool, one of the config's, or firmware (the board's control)")
    pc = cmds.add_parser("curve", help="replace a profile's points: here until the service restarts, with --host for good")
    pc.add_argument("profile")
    pc.add_argument("points", nargs="+", metavar="C:DUTY", help="for example 45:35 65:40 80:55 87:100")
    cmds.add_parser("clear", help="withdraw the team's setting of this machine (or of --host): its config profile and "
                    "its own commands hold again; the service keeps its current profile until it restarts")
    ph = cmds.add_parser("hold", help="keep one fan at a duty for a time, then return to the curve; for tuning, "
                        "on the machine itself only (no --host)")
    ph.add_argument("channel")
    ph.add_argument("duty", type=float, help="percent")
    ph.add_argument("time", help="for example 90s or 5m; 0 ends a hold")
    cmds.add_parser("probe", help="find each pwm's fan by changing fan speeds (AUDIBLE; asks for sudo)")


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


def _full_speed_at(limits: dict[str, Any]) -> str:
    """When the hot rule acts. A service installed before the rule had a delay does not report one: it
    acts at the first reading, as `hot_after_s` = 0 does."""
    hot_c, after = limits["hot_c"], limits.get("hot_after_s", 0)
    if not after:
        return f"full speed at once at {hot_c:g} C"
    return f"full speed after {after:g} s at {hot_c:g} C, at once at {hot_c + limits['critical_over_c']:g} C"


def render_status(st: dict[str, Any], now: float) -> str:
    temp = st["temperature"]
    head = f"profile {st['profile']}" if st["mode"] == "control" else "monitoring only"
    lines = [f"{head}  {temp['source']} {_value(temp['raw'], ' C')} (30 s mean {_value(temp['smoothed'], ' C')}, "
             f"{_full_speed_at(st['limits'])})"]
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
        print(f"curve {answer['profile']}: " + format_points(answer["points"]))
    elif answer["seconds"]:
        print(f"{answer['channel']}: {answer['duty']:g} % for {answer['seconds']:g} s")
    else:
        print(f"{answer['channel']}: back to the curve")
    return 0


def _report(host: str, states: list[dict[str, Any]]) -> dict[str, Any]:
    for state in states:
        if state["machine"] == host:
            return state
    raise NotFound(f"no worker reports from a machine called {host!r}; there are "
                   + (", ".join(s["machine"] for s in states) or "none"))


def _host_status(host: str, state: dict[str, Any], now: float, has_setting: bool) -> str:
    fans = state["fans"]
    if fans is None:
        raise ServiceUnavailable(f"{host} has no fan service (docs/fans.md)")
    if fans["running"] is False:
        raise ServiceUnavailable(f"the fan service of {host} does not run; start it there with `{START}`")
    if fans["running"] is None:
        raise ServiceUnavailable(f"{host}: {fans['error']}")
    lines = [render_status(fans, now)]
    if not has_setting:  # the worker's `wanted` may be older than a clear, by up to its read interval
        lines.append("no team setting")
    elif fans.get("refused"):
        lines.append(f"not in effect: {fans['refused']}")
    elif fans.get("wanted") and fans["wanted"] != fans["profile"]:
        lines.append(f"not in effect yet: profile {fans['wanted']}")
    age = now - state["t"]
    if age > STALE_S:
        lines.insert(0, f"{host} is offline; this is its state {fmt_age(age)} ago")
    return "\n".join(lines)


def run_host(args: argparse.Namespace, store: Any) -> int:
    """`dasteam fans --host H ...`, through the store."""
    cmd, host = args.fans_cmd, args.host
    if cmd in ("hold", "probe"):
        raise UsageError(f"{cmd} works only on the machine itself: run `dasteam fans {cmd}` on {host}, without --host")
    if cmd == "status":
        state, now = _report(host, store.fan_states()), time.time()
        print(json.dumps(state, indent=2) if args.json else
              _host_status(host, state, now, store.fan_setting(machine=host) is not None))
        return 0
    if cmd == "clear":
        was = store.clear_fan_setting(machine=host)
        print(json.dumps(was, indent=2) if args.json else
              f"{host}: the team's setting is withdrawn; the service keeps its profile until it restarts" if was else
              f"{host}: no team setting")
        return 0
    if cmd == "profile":
        setting, what = store.set_fan_setting(machine=host, profile=args.name), f"profile {args.name}"
    else:
        points = parse_points_args(args.points)
        setting = store.set_fan_setting(machine=host, curve={"profile": args.profile, "points": points})
        what = f"curve {args.profile} {format_points(points)}"
    print(json.dumps(setting, indent=2) if args.json else
          f"{host}: {what} is set; its worker applies it within seconds (`dasteam fans --host {host} status`)")
    return 0
