#!/usr/bin/env python3
# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam-fand`: a fan monitor and control service for one Linux machine (docs/fans.md).

This file is the whole program. It uses the standard library only and imports nothing from the
rest of dasteam: `dasteam install fans` copies it to `/usr/local/sbin/dasteam-fand`, where root runs
it, so that a change of the checkout cannot stop or alter a running service.

    dasteam-fand run        the service: one control loop and one Unix socket (systemd starts it)
    dasteam-fand release    the exit rule by itself (`ExecStopPost=`): full speed, then the board
    dasteam-fand probe      map each pwm to its tachometer by changing fan speeds; write a config

Rules the code keeps:

- The limits (`hot_c`, the floors, the longest hold) come from the root-owned config only. No request
  on the socket changes one, and every duty passes through its channel's floor.
- The safety rules (hot, blind, stall) lead to full speed, whatever profile or hold is active: at once,
  except that a CPU that stays hot without being critical gets a fast ramp (`HOT_SLEW_UP`).
- However the service ends, a channel it held is at full speed before the board gets it back.
- One thread does everything. It tells systemd's watchdog that it is alive only after a complete
  control step, so a loop that hangs anywhere is killed, and `release` runs.

Duties are percent (0 to 100) everywhere except in the kernel's files (0 to 255).
"""

from __future__ import annotations

import argparse
import fcntl
import grp
import json
import math
import os
import re
import selectors
import signal
import socket
import stat
import sys
import time
import tomllib
from collections import deque
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

DEFAULT_CONFIG = Path("/etc/dasteam/fans.toml")
DEFAULT_HWMON_ROOT = Path("/sys/class/hwmon")
DEFAULT_SOCKET = Path("/run/dasteam-fand.sock")
DEFAULT_STATE_DIR = Path("/run/dasteam-fand")

INTERVAL_S = 2.0  # one control step; far below the unit's WatchdogSec
SMOOTH_S = 30.0  # the curve reads the mean temperature of this window
HYSTERESIS_C = 4.0  # duty falls only this far under the temperature that raised it ...
HYSTERESIS_S = 30.0  # ... for this long
SLEW_UP = 2.0  # percent per second
SLEW_DOWN = 1.0
HOT_SLEW_UP = 5.0  # percent per second to full speed when hot; a critical reading does not ramp
HOT_HOLD_S = 60.0  # full speed this long after the last hot reading
STALL_S = 10.0  # 0 rpm for this long above the floor is a stall
WRITER_HOLD_S = 60.0  # another program's write is an alert until none was seen for this long
STALL_HOLD_S = 60.0  # a stalled fan turns this long at full speed before it is trusted again

# A temperature outside this range is a dead or disconnected sensor, not a CPU.
TEMP_MIN_C = 1.0
TEMP_MAX_C = 120.0

PWM_MAX = 255
MODE_FULL = 0  # pwmN_enable: no control, the fan runs at full speed (see `Service._watch_writer`)
MODE_MANUAL = 1  # pwmN_enable: the duty is what pwmN says; 2 and above are the board's own modes

DEFAULT_HOT_C = 88.0
DEFAULT_HOT_AFTER_S = 10.0
DEFAULT_CRITICAL_OVER_C = 5.0
DEFAULT_HOLD_MAX_S = 600.0

FIRMWARE = "firmware"  # the profile without a curve: the board controls the fans
Points = tuple[tuple[float, float], ...]
# (temperature in C, duty in percent); docs/fans.md, "Profiles" gives the reasons for `quiet`.
DEFAULT_PROFILES: dict[str, Points] = {
    "quiet": ((45, 35), (65, 40), (80, 55), (84, 78), (87, 100)),
    "balanced": ((40, 35), (60, 50), (75, 70), (85, 100)),
    "cool": ((35, 45), (55, 65), (70, 85), (80, 100)),
}
DEFAULT_PROFILE = "quiet"
MAX_POINTS = 16

MAX_CLIENTS = 16
MAX_LINE = 16 * 1024  # bytes of one request
CLIENT_IDLE_S = 60.0

STOP_SIGNALS = (signal.SIGTERM, signal.SIGINT, signal.SIGHUP)

EX_UNAVAILABLE = 69
EX_CONFIG = 78  # the unit does not restart on this one

_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,31}")
# Graphics cards have their own cooling and their own limits; the probe never touches them.
_GPU_CHIPS = ("amdgpu", "nouveau", "radeon", "i915", "xe", "nvidia")


class ConfigError(Exception):
    """The config cannot be used; the service does not start with it."""


class HardwareError(OSError):
    """A chip or sensor that the config names is not there."""


class RequestError(Exception):
    """A request on the socket is refused; the message goes back to the client."""


def log(message: str) -> None:
    print(f"dasteam-fand: {message}", file=sys.stderr, flush=True)


def pwm_from_duty(duty: float) -> int:
    """The register value for `duty` percent, rounded up so that a floor is never undercut."""
    return max(0, min(PWM_MAX, math.ceil(duty * PWM_MAX / 100.0 - 1e-6)))


def duty_from_pwm(pwm: int) -> float:
    return max(0.0, min(100.0, pwm * 100.0 / PWM_MAX))


# --- Hardware ---------------------------------------------------------------------------------


class Hwmon:
    """The kernel's hwmon tree. A chip is found by its driver name, because `hwmonN` numbers change
    from boot to boot; `device` (the name of the chip's device directory) tells two chips of one name
    apart. `root` is a parameter so that tests use a tree of ordinary files."""

    def __init__(self, root: str | Path = DEFAULT_HWMON_ROOT) -> None:
        self.root = Path(root)
        self._found: dict[tuple[str, str | None], Path] = {}
        self._resolved: dict[tuple[str, str | None, str], Path] = {}  # files found in a chip's directory

    def chips(self) -> list[tuple[str, str, Path]]:
        """(chip name, device name, directory) of every chip, in the kernel's order."""
        try:
            entries = [p for p in self.root.iterdir() if re.fullmatch(r"hwmon\d+", p.name)]
        except OSError:
            return []
        out = []
        for d in sorted(entries, key=lambda p: int(p.name[5:])):
            try:
                name = (d / "name").read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                continue
            dev = d / "device"
            out.append((name, dev.resolve().name if dev.exists() else "", d))
        return out

    def find(self, chip: str, device: str | None = None) -> Path:
        """The directory of `chip`. Raises `HardwareError` when there is none, or more than one."""
        key = (chip, device)
        cached = self._found.get(key)
        if cached is not None:
            return cached
        hits = [(dev, d) for name, dev, d in self.chips() if name == chip and device in (None, dev)]
        if not hits:
            raise HardwareError(f"no sensor chip {chip!r}" + (f" on device {device!r}" if device else ""))
        if len(hits) > 1:
            names = ", ".join(repr(dev) for dev, _ in hits)
            raise HardwareError(f"{len(hits)} chips are called {chip!r}: add device = one of {names}")
        self._found[key] = hits[0][1]
        return hits[0][1]

    def forget(self, chip: str, device: str | None = None) -> None:
        """Look the chip up again next time, and every file found in its directory (`resolve`): its
        driver may have been loaded anew."""
        self._found.pop((chip, device), None)
        for key in [k for k in self._resolved if k[:2] == (chip, device)]:
            del self._resolved[key]

    def resolve(self, chip: str, device: str | None, what: str, find: Callable[[Path], Path]) -> Path:
        """The file `find(directory of the chip)` names, looked up once: a steady control step then lists
        no directory. It is looked up again after `forget` of the chip, which every failed read does.
        A `find` that raises remembers nothing."""
        key = (chip, device, what)
        path = self._resolved.get(key)
        if path is None:
            path = self._resolved[key] = find(self.find(chip, device))
        return path

    def read_int(self, path: Path) -> int:
        """The number in `path`; raises `OSError`, also for a file that holds no number."""
        text = path.read_text(encoding="ascii", errors="replace").strip()
        try:
            return int(text)
        except ValueError:
            raise OSError(f"{path}: not a number: {text[:20]!r}") from None

    def write_int(self, path: Path, value: int) -> None:
        fd = os.open(path, os.O_WRONLY)  # never creates a file
        try:
            os.write(fd, f"{value}\n".encode("ascii"))
        finally:
            os.close(fd)

    def writable(self, path: Path) -> bool:
        """Does the driver accept writes? The mode bits say so; `access(2)` says yes to root always."""
        try:
            return bool(path.stat().st_mode & 0o222)
        except OSError:
            return False


@dataclass(frozen=True)
class PwmRef:
    """One pwm output, by the names that survive a boot."""

    name: str
    chip: str
    device: str | None
    pwm: int

    def paths(self, hw: Hwmon) -> tuple[Path, Path]:
        """(duty file, mode file)."""
        d = hw.find(self.chip, self.device)
        return d / f"pwm{self.pwm}", d / f"pwm{self.pwm}_enable"

    def controllable(self, hw: Hwmon) -> bool:
        duty, mode = self.paths(hw)
        return hw.writable(duty) and hw.writable(mode)

    def set_full(self, hw: Hwmon) -> None:
        """Full speed in manual mode. Tries both writes even if the first fails; raises the first error."""
        duty, mode = self.paths(hw)
        first: OSError | None = None
        for path, value in ((mode, MODE_MANUAL), (duty, PWM_MAX)):
            try:
                hw.write_int(path, value)
            except OSError as e:
                first = first or e
        if first is not None:
            raise first


def is_firmware_mode(mode: int | None) -> bool:
    return mode is not None and mode > MODE_MANUAL


def hand_back(hw: Hwmon, items: Iterable[tuple[PwmRef, int | None]]) -> list[str]:
    """The exit rule, for each (output, the board's mode or None when it is not known):

    1. every output goes to full speed in manual mode;
    2. then each output whose board mode is known goes back to that mode, and stays at full speed
       if the board does not take the mode.

    Full speed comes first because a board may not resume control when its mode is written. An
    output that already is in its board mode is left alone, so the rule can run twice. Returns what
    failed; an output's failure never keeps the others from being handled."""
    errors: list[str] = []
    held: list[tuple[PwmRef, int | None]] = []
    for ref, mode in items:
        hw.forget(ref.chip, ref.device)
        try:
            if is_firmware_mode(mode) and hw.read_int(ref.paths(hw)[1]) == mode:
                continue
        except HardwareError as e:
            errors.append(f"{ref.name}: {e}")
            continue
        except OSError:
            pass  # unknown state: treat it as held
        held.append((ref, mode))
        try:
            ref.set_full(hw)
        except OSError as e:
            errors.append(f"{ref.name}: full speed: {e}")
    for ref, mode in held:
        if mode is None or not is_firmware_mode(mode):
            continue
        try:
            mode_file = ref.paths(hw)[1]
            hw.write_int(mode_file, mode)
            got = hw.read_int(mode_file)
            if got == mode:
                continue
            errors.append(f"{ref.name}: the board's mode {mode} was not taken (it reads {got})")
        except OSError as e:
            errors.append(f"{ref.name}: the board's mode {mode}: {e}")
        try:
            ref.set_full(hw)
        except OSError as e:
            errors.append(f"{ref.name}: full speed: {e}")
    return errors


# --- Config -----------------------------------------------------------------------------------


@dataclass(frozen=True)
class ChannelConfig:
    name: str
    chip: str
    device: str | None = None
    pwm: int | None = None  # None: a fan that is only watched
    fan: int | None = None  # the tachometer (fanN_input) that belongs to it
    floor: float = 100.0
    firmware_mode: int | None = None  # pwmN_enable for the board's control, when it cannot be read at start

    @property
    def ref(self) -> PwmRef | None:
        return None if self.pwm is None else PwmRef(self.name, self.chip, self.device, self.pwm)


@dataclass(frozen=True)
class Config:
    channels: tuple[ChannelConfig, ...]
    temp_chip: str
    temp_device: str | None = None
    temp_label: str | None = None
    temp_input: int | None = None
    profile: str = DEFAULT_PROFILE
    profiles: dict[str, Points] = field(default_factory=lambda: dict(DEFAULT_PROFILES))
    hot_c: float = DEFAULT_HOT_C
    hot_after_s: float = DEFAULT_HOT_AFTER_S  # hot when every reading for this long is at hot_c or above
    critical_over_c: float = DEFAULT_CRITICAL_OVER_C  # one reading this far above hot_c is critical
    hold_max_s: float = DEFAULT_HOLD_MAX_S
    socket_path: Path = DEFAULT_SOCKET
    socket_group: str | None = None


def _number(value: Any) -> float | None:
    """`value` as a finite float; None for anything else (a bool is not a number here)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        out = float(value)
    except OverflowError:
        return None
    return out if math.isfinite(out) else None


def parse_points(value: Any) -> Points:
    """A curve: [[temperature, duty], ...], temperatures rising, duties never falling.
    Raises `ValueError`."""
    if not isinstance(value, (list, tuple)) or not 1 <= len(value) <= MAX_POINTS:
        raise ValueError(f"a curve is a list of 1 to {MAX_POINTS} [temperature, duty] points")
    out: list[tuple[float, float]] = []
    for item in value:
        pair = [_number(x) for x in item] if isinstance(item, (list, tuple)) else []
        if len(pair) != 2 or pair[0] is None or pair[1] is None:
            raise ValueError(f"not a [temperature, duty] point: {item!r}"[:120])
        temp, duty = pair[0], pair[1]
        if out and temp <= out[-1][0]:
            raise ValueError("the temperatures of a curve must rise")
        if out and duty < out[-1][1]:
            raise ValueError("the duties of a curve must not fall as the temperature rises")
        out.append((temp, duty))
    return tuple(out)


def _table(raw: dict[str, Any], key: str, allowed: set[str]) -> dict[str, Any]:
    table = raw.get(key, {})
    if not isinstance(table, dict):
        raise ConfigError(f"[{key}] is not a table")
    _known(table, allowed, f"[{key}]")
    return table


def _known(table: dict[str, Any], allowed: set[str], where: str) -> None:
    unknown = sorted(set(table) - allowed)
    if unknown:  # a misspelt limit must not pass as an absent one
        raise ConfigError(f"{where}: unknown key {', '.join(unknown)}")


def _text(table: dict[str, Any], key: str, where: str, *, required: bool = False) -> str | None:
    value = table.get(key)
    if value is None and not required:
        return None
    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where}: {key} must be a non-empty string")
    return value


def _index(table: dict[str, Any], key: str, where: str) -> int | None:
    value = table.get(key)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 99:
        raise ConfigError(f"{where}: {key} must be the number in the kernel's file name (1 or more)")
    return value


def _ranged(table: dict[str, Any], key: str, where: str, low: float, high: float, default: float) -> float:
    if key not in table:
        return default
    value = _number(table[key])
    if value is None or not low <= value <= high:
        raise ConfigError(f"{where}: {key} must be a number from {low:g} to {high:g}")
    return value


def _channel(table: Any, no: int) -> ChannelConfig:
    where = f"[[channels]] number {no}"
    if not isinstance(table, dict):
        raise ConfigError(f"{where} is not a table")
    _known(table, {"name", "chip", "device", "pwm", "fan", "floor", "firmware_mode"}, where)
    name = _text(table, "name", where, required=True)
    chip = _text(table, "chip", where, required=True)
    assert name is not None and chip is not None
    if not _NAME_RE.fullmatch(name):
        raise ConfigError(f"{where}: name must be letters, digits, '.', '_' or '-'")
    where = f"channel {name}"
    pwm, fan = _index(table, "pwm", where), _index(table, "fan", where)
    mode = table.get("firmware_mode")
    if pwm is None:
        if fan is None:
            raise ConfigError(f"{where}: needs pwm, fan or both")
        if "floor" in table or mode is not None:
            raise ConfigError(f"{where}: floor and firmware_mode need a pwm")
    elif "floor" not in table:
        raise ConfigError(f"{where}: a channel with a pwm needs a floor (its lowest duty in percent)")
    if mode is not None and (isinstance(mode, bool) or not isinstance(mode, int) or not 2 <= mode <= 99):
        raise ConfigError(f"{where}: firmware_mode must be a pwmN_enable value of 2 or more")
    return ChannelConfig(
        name=name, chip=chip, device=_text(table, "device", where), pwm=pwm, fan=fan,
        floor=_ranged(table, "floor", where, 0, 100, 100.0), firmware_mode=mode)


def parse_config(text: str) -> Config:
    """The config of a TOML text. Raises `ConfigError`, naming what is wrong."""
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as e:
        raise ConfigError(f"not valid TOML: {e}") from None
    _known(raw, {"profile", "socket", "temperature", "limits", "channels", "profiles"}, "the config")

    limits = _table(raw, "limits", {"hot_c", "hot_after_s", "critical_over_c", "hold_max_s"})
    sock = _table(raw, "socket", {"path", "group"})
    temp = _table(raw, "temperature", {"chip", "device", "label", "input"})
    temp_chip = _text(temp, "chip", "[temperature]", required=True)
    assert temp_chip is not None
    label, number = _text(temp, "label", "[temperature]"), _index(temp, "input", "[temperature]")
    if (label is None) == (number is None):
        raise ConfigError("[temperature] needs either label or input (the N of tempN_input)")

    rows = raw.get("channels", [])
    if not isinstance(rows, list) or not rows:
        raise ConfigError("no [[channels]]: name at least one fan")
    channels = tuple(_channel(row, no) for no, row in enumerate(rows, 1))
    seen: set[Any] = set()
    for ch in channels:
        for key in [ch.name] + ([(ch.chip, ch.device, ch.pwm)] if ch.pwm is not None else []):
            if key in seen:
                raise ConfigError(f"channel {ch.name}: its name or its pwm is used twice")
            seen.add(key)

    profiles = dict(DEFAULT_PROFILES)
    curves = raw.get("profiles", {})
    if not isinstance(curves, dict):
        raise ConfigError("[profiles] is not a table")
    for name, points in curves.items():
        if name == FIRMWARE:
            raise ConfigError(f"profile {FIRMWARE} is the board's own control and has no points")
        if not _NAME_RE.fullmatch(name):
            raise ConfigError(f"profile {name!r}: a name is letters, digits, '.', '_' or '-'")
        try:
            profiles[name] = parse_points(points)
        except ValueError as e:
            raise ConfigError(f"profile {name}: {e}") from None
        if any(not 0 <= duty <= 100 for _, duty in profiles[name]):
            raise ConfigError(f"profile {name}: duties are percent, from 0 to 100")
    profile = raw.get("profile", DEFAULT_PROFILE)
    if profile != FIRMWARE and (not isinstance(profile, str) or profile not in profiles):
        raise ConfigError(f"profile {profile!r} is not one of {', '.join([*profiles, FIRMWARE])}")

    path = _text(sock, "path", "[socket]")
    if path is not None and not path.startswith("/"):
        raise ConfigError("[socket]: path must be absolute")
    return Config(
        channels=channels, temp_chip=temp_chip, temp_device=_text(temp, "device", "[temperature]"),
        temp_label=label, temp_input=number, profile=profile, profiles=profiles,
        hot_c=_ranged(limits, "hot_c", "[limits]", 50, 105, DEFAULT_HOT_C),
        hot_after_s=_ranged(limits, "hot_after_s", "[limits]", 0, 60, DEFAULT_HOT_AFTER_S),
        critical_over_c=_ranged(limits, "critical_over_c", "[limits]", 1, 15, DEFAULT_CRITICAL_OVER_C),
        hold_max_s=_ranged(limits, "hold_max_s", "[limits]", 1, 3600, DEFAULT_HOLD_MAX_S),
        socket_path=Path(path) if path else DEFAULT_SOCKET, socket_group=_text(sock, "group", "[socket]"))


def load_config(path: Path) -> Config:
    """The config at `path`. Its limits protect the machine, so a file that someone other than the
    service's user (root) can change is refused."""
    try:
        with path.open("rb") as f:
            st = os.fstat(f.fileno())
            data = f.read()
    except OSError as e:
        raise ConfigError(f"{path}: {e.strerror or e}") from None
    if st.st_uid != os.geteuid() or st.st_mode & 0o022:
        raise ConfigError(f"{path}: must belong to the service's user and be writable by it alone "
                          "(chown root:root, chmod 644)")
    try:
        cfg = parse_config(data.decode("utf-8"))
        if cfg.socket_group is not None:
            try:
                grp.getgrnam(cfg.socket_group)
            except KeyError:
                raise ConfigError(f"[socket]: no group {cfg.socket_group!r} on this machine") from None
        return cfg
    except UnicodeDecodeError:
        raise ConfigError(f"{path}: not UTF-8 text") from None
    except ConfigError as e:
        raise ConfigError(f"{path}: {e}") from None


# --- Saved state: which outputs the service holds, and the board's mode of each -----------------


def save_modes(state_dir: Path, items: Sequence[tuple[PwmRef, int | None]]) -> None:
    rows = [{"name": r.name, "chip": r.chip, "device": r.device, "pwm": r.pwm, "mode": m} for r, m in items]
    tmp = state_dir / "modes.json.tmp"
    tmp.write_text(json.dumps(rows), encoding="utf-8")
    tmp.replace(state_dir / "modes.json")


def load_modes(state_dir: Path) -> list[tuple[PwmRef, int | None]]:
    """What `save_modes` wrote; empty when there is no usable file."""
    try:
        rows = json.loads((state_dir / "modes.json").read_text(encoding="utf-8"))
        return [(PwmRef(str(r["name"]), str(r["chip"]), r["device"], int(r["pwm"])),
                 None if r["mode"] is None else int(r["mode"])) for r in rows]
    except (OSError, ValueError, KeyError, TypeError):
        return []


def outputs_to_release(hw: Hwmon, state_dir: Path, cfg: Config | None) -> list[tuple[PwmRef, int | None]]:
    """What the exit rule applies to when no service object is there to say it: the outputs that the
    last run saved; else the config's; else, with neither, every output that is in manual mode,
    because a duty nobody controls any more must not stay low."""
    saved = load_modes(state_dir)
    if saved:
        return saved
    if cfg is not None:
        return [(c.ref, c.firmware_mode) for c in cfg.channels
                if c.ref is not None and _controllable(hw, c.ref)]
    out: list[tuple[PwmRef, int | None]] = []
    for chip, dev, d in hw.chips():
        for no in _numbers(d, r"pwm(\d+)"):
            ref = PwmRef(f"{chip}/pwm{no}", chip, dev or None, no)
            try:
                if ref.controllable(hw) and hw.read_int(ref.paths(hw)[1]) == MODE_MANUAL:
                    out.append((ref, None))
            except OSError:
                continue
    return out


def _controllable(hw: Hwmon, ref: PwmRef) -> bool:
    try:
        return ref.controllable(hw)
    except HardwareError:
        return False


def _numbers(d: Path, pattern: str) -> list[int]:
    try:
        return sorted(int(m[1]) for p in d.iterdir() if (m := re.fullmatch(pattern, p.name)))
    except OSError:
        return []


# --- Control ----------------------------------------------------------------------------------


def curve_duty(points: Points, temp: float) -> float:
    """The duty at `temp`: linear between the points, constant outside them."""
    if temp <= points[0][0]:
        return points[0][1]
    for (t0, d0), (t1, d1) in zip(points, points[1:]):
        if temp <= t1:
            return d0 + (d1 - d0) * (temp - t0) / (t1 - t0)
    return points[-1][1]


def slew(current: float, target: float, dt: float, up: float = SLEW_UP) -> float:
    """`current` moved towards `target` by at most what the slew limits allow in `dt` seconds."""
    if target > current:
        return min(target, current + up * dt)
    return max(target, current - SLEW_DOWN * dt)


class Smoother:
    """The moving average of the readings of the last `SMOOTH_S` seconds."""

    def __init__(self) -> None:
        self._readings: deque[tuple[float, float]] = deque()

    def add(self, now: float, temp: float) -> float:
        self._readings.append((now, temp))
        while self._readings[0][0] <= now - SMOOTH_S:
            self._readings.popleft()
        return sum(t for _, t in self._readings) / len(self._readings)

    def clear(self) -> None:
        self._readings.clear()


class Hysteresis:
    """The temperature the curve is read at. It follows a rise at once. It follows a fall only after
    the input has been `HYSTERESIS_C` under it for `HYSTERESIS_S` seconds without a break."""

    def __init__(self) -> None:
        self.at: float | None = None
        self._below_since: float | None = None

    def add(self, now: float, temp: float) -> float:
        if self.at is None or temp >= self.at:
            self.at, self._below_since = temp, None
        elif temp > self.at - HYSTERESIS_C:
            self._below_since = None
        elif self._below_since is None:
            self._below_since = now
        elif now - self._below_since >= HYSTERESIS_S:
            self.at, self._below_since = temp, None
        return self.at

    def clear(self) -> None:
        self.at = self._below_since = None


class HotRule:
    """The state of the hot rule. A reading is hot when every reading of the last `hot_after_s` seconds,
    itself included, was at `hot_c` or above; one reading `critical_over_c` above `hot_c` is critical.
    Only such readings start the rule or extend it: a short peak does neither, or a peak a minute
    would keep the fans at full speed. With `hot_after_s` = 0 every hot reading acts like a critical one."""

    def __init__(self, cfg: Config) -> None:
        self.cfg = cfg
        self._since: float | None = None  # the first reading of the unbroken run at `hot_c` or above
        self._hot_until: float | None = None
        self._critical_until: float | None = None

    def add(self, now: float, temp: float | None) -> str | None:
        """Take one raw reading (None: there is none, which breaks a run). Returns what is wrong when it
        is hot or critical."""
        cfg = self.cfg
        if temp is None or temp < cfg.hot_c:
            self._since = None
            return None
        if self._since is None:
            self._since = now
        critical_c = cfg.hot_c + cfg.critical_over_c
        if temp >= critical_c or cfg.hot_after_s == 0:
            self._critical_until = now + HOT_HOLD_S
        elif now - self._since < cfg.hot_after_s:
            return None
        self._hot_until = now + HOT_HOLD_S
        if temp >= critical_c:
            return f"{temp:.1f} C, the critical limit is {critical_c:g} C"
        return f"{temp:.1f} C, the limit is {cfg.hot_c:g} C"

    def hot(self, now: float) -> bool:
        """In effect: the fans go to full speed, or stay there."""
        return self._hot_until is not None and now < self._hot_until

    def critical(self, now: float) -> bool:
        """In effect, and without a ramp."""
        return self._critical_until is not None and now < self._critical_until


class Channel:
    """One fan: its config, what the service last set, and its stall watch."""

    def __init__(self, cfg: ChannelConfig, controllable: bool) -> None:
        self.cfg = cfg
        self.ref = cfg.ref if controllable else None  # None: watched only
        self.firmware_mode: int | None = None
        self.duty: float | None = None  # what the service last set; None while the board controls it
        self.rpm: int | None = None
        self.pwm: int | None = None  # as read back
        self.accepted: int | None = None  # what `pwm` read right after the last write
        self.other_writer_until: float | None = None
        self.other_writer_saw = ""  # the values of the latest step that found another writer
        self.mode = "monitor"  # monitor, curve, hold, firmware or full
        self.hold: tuple[float, float] | None = None  # (duty, end on the monotonic clock)
        self.stalled = False
        self._zero_since: float | None = None
        self._turning_since: float | None = None

    def watch_stall(self, now: float) -> None:
        """Update `stalled` from the last readings. An unreadable tachometer proves neither a
        standing nor a turning fan and changes nothing."""
        if self.rpm is None:
            return
        if self.stalled:
            if self.rpm == 0:
                self._turning_since = None
            elif self._turning_since is None:
                self._turning_since = now
            elif now - self._turning_since >= STALL_HOLD_S:
                self.stalled, self._zero_since = False, None
            return
        above_floor = self.pwm is not None and self.pwm > pwm_from_duty(self.cfg.floor)
        if self.rpm != 0 or not above_floor:
            self._zero_since = None
        elif self._zero_since is None:
            self._zero_since = now
        elif now - self._zero_since >= STALL_S:
            self.stalled, self._turning_since = True, None


class Service:
    """The control state of one machine. `tick` is one control step; `handle` answers one request.
    `clock` (monotonic) and `wall` are parameters so that tests need no real time."""

    def __init__(self, cfg: Config, hw: Hwmon, state_dir: Path, *,
                 clock: Callable[[], float] = time.monotonic, wall: Callable[[], float] = time.time) -> None:
        self.cfg = cfg
        self.hw = hw
        self.state_dir = state_dir
        self.clock = clock
        self.wall = wall
        self.profile = cfg.profile
        self.profiles = dict(cfg.profiles)
        self.channels: list[Channel] = []
        self.raw: float | None = None
        self.smoothed: float | None = None
        self.alerts: dict[str, str] = {}  # what is wrong now, by "<kind>" or "<kind>:<channel>"
        self.last_event: dict[str, Any] | None = None  # the last safety event
        self._smoother = Smoother()
        self._hysteresis = Hysteresis()
        self._hot = HotRule(cfg)
        self._last_tick: float | None = None

    @property
    def controls(self) -> bool:
        return any(ch.ref is not None for ch in self.channels)

    def start(self) -> None:
        """Resolve the config's chips and save each output's board mode, before anything is
        written. Raises `OSError` or `ConfigError`; nothing has been written then."""
        self.hw.find(self.cfg.temp_chip, self.cfg.temp_device)
        if self.cfg.temp_label is not None:
            self._temp_file()
        before = {(r.chip, r.device, r.pwm): m for r, m in load_modes(self.state_dir)}
        channels, saved = [], []
        for c in self.cfg.channels:
            self.hw.find(c.chip, c.device)
            ref = c.ref
            ch = Channel(c, ref is not None and ref.controllable(self.hw))
            if ch.ref is not None:
                found = self.hw.read_int(ch.ref.paths(self.hw)[1])
                # In manual mode already: an earlier run or another program left it so. The board's
                # mode is then the one saved earlier, or not known.
                ch.firmware_mode = c.firmware_mode or (
                    found if is_firmware_mode(found) else before.get((c.chip, c.device, c.pwm)))
                if found == MODE_MANUAL and (c.chip, c.device, c.pwm) not in before:
                    log(f"{c.name}: already in manual mode, set by something else; if a program still "
                        "writes this fan, stop it")
                saved.append((ch.ref, ch.firmware_mode))
            channels.append(ch)
        self._check_firmware(channels, self.profile)
        save_modes(self.state_dir, saved)
        self.channels = channels
        if not self.controls:
            log("no pwm here accepts writes: monitoring only")

    @staticmethod
    def _check_firmware(channels: list[Channel], profile: str) -> None:
        unknown = [ch.cfg.name for ch in channels if ch.ref is not None and ch.firmware_mode is None]
        if profile == FIRMWARE and unknown:
            raise ConfigError(f"the board's mode of {', '.join(unknown)} is not known: "
                                "set firmware_mode in the config to use the firmware profile")

    # The control step

    def _temp_file(self) -> Path:
        if self.cfg.temp_input is not None:
            return self.hw.find(self.cfg.temp_chip, self.cfg.temp_device) / f"temp{self.cfg.temp_input}_input"
        return self.hw.resolve(self.cfg.temp_chip, self.cfg.temp_device, f"temp:{self.cfg.temp_label}", self._labelled_temp)

    def _labelled_temp(self, d: Path) -> Path:
        for no in _numbers(d, r"temp(\d+)_label"):
            try:
                if (d / f"temp{no}_label").read_text(encoding="utf-8", errors="replace").strip() == self.cfg.temp_label:
                    return d / f"temp{no}_input"
            except OSError:
                continue
        raise HardwareError(f"chip {self.cfg.temp_chip!r} has no temperature labelled {self.cfg.temp_label!r}")

    def _read_temp(self) -> tuple[float | None, str]:
        """(temperature, "") or (None, why there is none)."""
        try:
            temp = self.hw.read_int(self._temp_file()) / 1000.0
        except OSError as e:
            self.hw.forget(self.cfg.temp_chip, self.cfg.temp_device)
            return None, f"the temperature cannot be read: {e}"
        if not TEMP_MIN_C <= temp <= TEMP_MAX_C:
            return None, f"the temperature is implausible: {temp:g} C"
        return temp, ""

    def _read_channel(self, ch: Channel) -> int | None:
        """Read the tachometer and the duty; returns the mode register (None: not read)."""
        c = ch.cfg
        ch.rpm = ch.pwm = mode = None
        try:
            d = self.hw.find(c.chip, c.device)
        except HardwareError:
            return None
        try:
            if c.fan is not None:
                ch.rpm = max(0, self.hw.read_int(d / f"fan{c.fan}_input"))
        except OSError:
            self.hw.forget(c.chip, c.device)
        try:
            if c.pwm is not None:
                ch.pwm = self.hw.read_int(d / f"pwm{c.pwm}")
                mode = self.hw.read_int(d / f"pwm{c.pwm}_enable")
        except OSError:
            self.hw.forget(c.chip, c.device)
        return mode

    def _alert(self, key: str, detail: str | None, *, safety: bool) -> None:
        """Set (or, with None, clear) an alert. Only a change is logged; a safety rule's start is
        also the last safety event."""
        if detail is None:
            if self.alerts.pop(key, None) is not None:
                log(f"{key}: over")
            return
        if key not in self.alerts:
            log(f"{key}: {detail}")
            if safety:
                kind, _, channel = key.partition(":")
                self.last_event = {"t": self.wall(), "kind": kind, "channel": channel or None, "detail": detail}
        self.alerts[key] = detail

    def tick(self) -> None:
        now = self.clock()
        # A long gap (a suspended machine) must not count as time to ramp in.
        dt = INTERVAL_S if self._last_tick is None else min(max(0.0, now - self._last_tick), 2 * INTERVAL_S)
        self._last_tick = now

        self.raw, blind = self._read_temp()
        if self.raw is None:
            self.smoothed = None
            self._smoother.clear()
            self._hysteresis.clear()
        else:
            self.smoothed = self._smoother.add(now, self.raw)
            self._hysteresis.add(now, self.smoothed)
        too_hot = self._hot.add(now, self.raw)
        hot, critical = self._hot.hot(now), self._hot.critical(now)
        if too_hot or not hot:
            self._alert("hot", too_hot, safety=True)
        self._alert("blind", blind or None, safety=True)

        for ch in self.channels:
            mode = self._read_channel(ch)
            ch.watch_stall(now)
            self._alert(f"stall:{ch.cfg.name}",
                        f"0 rpm for {STALL_S:g} s above the floor" if ch.stalled else None, safety=True)
            if ch.ref is not None:
                self._control(ch, mode, now, dt, hot=hot, full=critical or bool(blind) or ch.stalled)

    def _control(self, ch: Channel, mode: int | None, now: float, dt: float, *, hot: bool, full: bool) -> None:
        """Set one fan. `full`: full speed at once; `hot`: full speed by the fast ramp."""
        assert ch.ref is not None
        if ch.hold is not None and now >= ch.hold[1]:
            ch.hold = None
        if not (hot or full) and ch.hold is None and self.profile == FIRMWARE:
            self._to_firmware(ch, mode)
            return
        if ch.duty is None:  # the board had it: continue from the duty it left
            ch.duty = 100.0 if ch.pwm is None else duty_from_pwm(ch.pwm)
        if full:
            ch.mode, duty = "full", 100.0
        elif hot:
            ch.mode, duty = "full", max(ch.cfg.floor, slew(ch.duty, 100.0, dt, HOT_SLEW_UP))
        else:
            if ch.hold is not None:
                ch.mode, target = "hold", ch.hold[0]
            else:
                assert self._hysteresis.at is not None  # it is None only while blind
                ch.mode, target = "curve", curve_duty(self.profiles[self.profile], self._hysteresis.at)
            duty = max(ch.cfg.floor, slew(ch.duty, min(100.0, max(ch.cfg.floor, target)), dt))
        want = pwm_from_duty(duty)
        self._watch_writer(ch, mode, now)
        try:
            duty_file, mode_file = ch.ref.paths(self.hw)
            if mode != MODE_MANUAL:
                self.hw.write_int(mode_file, MODE_MANUAL)
            if mode != MODE_MANUAL or ch.pwm != ch.accepted or want != pwm_from_duty(ch.duty) or ch.accepted is None:
                self.hw.write_int(duty_file, want)
                ch.accepted = self.hw.read_int(duty_file)  # a driver may round
        except OSError as e:
            # `ch.duty` stays what was last accepted; the next step tries again.
            self.hw.forget(ch.cfg.chip, ch.cfg.device)
            ch.accepted = None
            self._alert(f"write:{ch.cfg.name}", f"the duty cannot be set: {e}", safety=True)
            return
        ch.duty, ch.pwm = duty, ch.accepted
        self._alert(f"write:{ch.cfg.name}", None, safety=True)

    def _watch_writer(self, ch: Channel, mode: int | None, now: float) -> None:
        """An alert when the fan is not as this service left it: two programs that write one fan
        disturb each other, and only the machine's owner can stop the other one.

        The mode does not always read back as written: the kernel's nct6775 driver has no register for
        "no control" and reports `MODE_FULL` for manual mode at the highest duty. So that mode, at the
        highest duty this service set, is its own setting."""
        own_full = mode == MODE_FULL and ch.pwm == ch.accepted == PWM_MAX
        if ch.accepted is not None and mode is not None and not own_full and (
                mode != MODE_MANUAL or ch.pwm not in (None, ch.accepted)):
            ch.other_writer_until = now + WRITER_HOLD_S
            # The three values compared above, so that a false positive can be told from a writer.
            ch.other_writer_saw = f"mode={mode} pwm_read={ch.pwm} accepted={ch.accepted}"
        seen = ch.other_writer_until is not None and now < ch.other_writer_until
        self._alert(f"writer:{ch.cfg.name}",
                    f"another program changes this fan ({ch.other_writer_saw})" if seen else None, safety=False)

    def _to_firmware(self, ch: Channel, mode: int | None) -> None:
        assert ch.ref is not None
        ch.mode, ch.accepted = FIRMWARE, None
        if mode is not None and mode == ch.firmware_mode:
            ch.duty = None
            self._alert(f"write:{ch.cfg.name}", None, safety=True)
            return
        errors = hand_back(self.hw, [(ch.ref, ch.firmware_mode)])
        ch.duty = 100.0 if errors else None
        self._alert(f"write:{ch.cfg.name}", "; ".join(errors) or None, safety=True)

    def release(self) -> list[str]:
        """The exit rule for the outputs this service holds."""
        return hand_back(self.hw, [(ch.ref, ch.firmware_mode) for ch in self.channels if ch.ref is not None])

    # Requests

    def handle(self, request: Any) -> dict[str, Any]:
        """The answer to one request, a JSON object with `cmd`. Never raises for a bad request."""
        commands: dict[str, tuple[set[str], Callable[..., dict[str, Any]]]] = {
            "status": (set(), self.status),
            "profile": ({"name"}, self.set_profile),
            "curve": ({"profile", "points"}, self.set_curve),
            "hold": ({"channel", "duty", "seconds"}, self.set_hold),
        }
        try:
            if not isinstance(request, dict):
                raise RequestError("a request is one JSON object per line")
            cmd = request.get("cmd")
            if not isinstance(cmd, str) or cmd not in commands:
                raise RequestError(f"cmd must be one of {', '.join(commands)}")
            keys, command = commands[cmd]
            args = {k: v for k, v in request.items() if k != "cmd"}
            if set(args) != keys:
                raise RequestError(f"{cmd} takes {', '.join(sorted(keys)) or 'nothing'}")
            return {"ok": True, **command(**args)}
        except RequestError as e:
            return {"ok": False, "error": str(e)}

    def _need_control(self) -> None:
        if not self.controls:
            raise RequestError("this machine is monitored only: no pwm here accepts writes")

    def status(self) -> dict[str, Any]:
        now = self.clock()
        return {
            "mode": "control" if self.controls else "monitor",
            "profile": self.profile if self.controls else None,
            "profiles": {name: [list(p) for p in points] for name, points in self.profiles.items()},
            "temperature": {
                "source": f"{self.cfg.temp_chip}/{self.cfg.temp_label or f'temp{self.cfg.temp_input}'}",
                "raw": self.raw,
                "smoothed": None if self.smoothed is None else round(self.smoothed, 1),
            },
            "limits": {"hot_c": self.cfg.hot_c, "hot_after_s": self.cfg.hot_after_s,
                       "critical_over_c": self.cfg.critical_over_c, "hold_max_s": self.cfg.hold_max_s},
            "channels": [{
                "name": ch.cfg.name,
                "duty": None if ch.pwm is None else round(duty_from_pwm(ch.pwm), 1),
                "pwm": ch.pwm,
                "rpm": ch.rpm,
                "mode": ch.mode,
                "floor": ch.cfg.floor if ch.ref is not None else None,
                "hold_s": None if ch.hold is None else max(0, round(ch.hold[1] - now)),
            } for ch in self.channels],
            "alerts": [{"kind": k.partition(":")[0], "channel": k.partition(":")[2] or None, "detail": d}
                       for k, d in self.alerts.items()],
            "last_event": self.last_event,
        }

    def set_profile(self, name: Any) -> dict[str, Any]:
        self._need_control()
        if not isinstance(name, str) or (name != FIRMWARE and name not in self.profiles):
            raise RequestError(f"no such profile; there are {', '.join([*self.profiles, FIRMWARE])}")
        try:
            self._check_firmware(self.channels, name)
        except ConfigError as e:
            raise RequestError(str(e)) from None
        if name != self.profile:
            log(f"profile {self.profile} -> {name}")
            self.profile = name
            self._restart_hysteresis()
        return {"profile": name}

    def _restart_hysteresis(self) -> None:
        """A new curve starts from the temperature now, not from the peak the old one kept."""
        self._hysteresis.clear()
        if self.smoothed is not None:
            self._hysteresis.add(self.clock(), self.smoothed)

    def set_curve(self, profile: Any, points: Any) -> dict[str, Any]:
        self._need_control()
        if profile == FIRMWARE:
            raise RequestError(f"profile {FIRMWARE} is the board's own control and has no points")
        if not isinstance(profile, str) or profile not in self.profiles:
            raise RequestError(f"no such profile; there are {', '.join(self.profiles)}")
        try:
            clamped = self.clamp_points(parse_points(points))
        except ValueError as e:
            raise RequestError(str(e)) from None
        self.profiles[profile] = clamped
        log(f"curve {profile}: " + " ".join(f"{t:g}:{d:g}" for t, d in clamped))
        if profile == self.profile:
            self._restart_hysteresis()
        return {"profile": profile, "points": [list(p) for p in clamped]}

    def clamp_points(self, points: Points) -> Points:
        """`points` inside the limits: a duty from the lowest floor to 100, a temperature from 0 to
        `hot_c`. Of points that fall on one temperature, the highest duty stays."""
        low = min(ch.cfg.floor for ch in self.channels if ch.ref is not None)
        out: dict[float, float] = {}
        for temp, duty in points:
            temp = min(self.cfg.hot_c, max(0.0, temp))
            out[temp] = max(out.get(temp, 0.0), min(100.0, max(low, duty)))
        return tuple(out.items())

    def set_hold(self, channel: Any, duty: Any, seconds: Any) -> dict[str, Any]:
        self._need_control()
        ch = next((c for c in self.channels if c.cfg.name == channel and c.ref is not None), None)
        if ch is None:
            names = ", ".join(c.cfg.name for c in self.channels if c.ref is not None)
            raise RequestError(f"no such channel to control; there are {names}")
        want, length = _number(duty), _number(seconds)
        if want is None or length is None or length < 0:
            raise RequestError("duty is a number (percent) and seconds a number of 0 or more (0 ends a hold)")
        want, length = min(100.0, max(ch.cfg.floor, want)), min(self.cfg.hold_max_s, length)
        ch.hold = (want, self.clock() + length) if length > 0 else None
        log(f"hold {ch.cfg.name} at {want:g} % for {length:g} s")
        return {"channel": ch.cfg.name, "duty": want, "seconds": length}


# --- The socket and the loop --------------------------------------------------------------------


def notify(message: str) -> None:
    """Tell systemd (`Type=notify`) something; nothing to do when it did not start us."""
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM | socket.SOCK_CLOEXEC) as s:
            s.setblocking(False)
            s.sendto(message.encode("utf-8"), address)
    except OSError as e:
        log(f"cannot notify systemd: {e}")


def bind_socket(path: Path, group: str | None) -> socket.socket:
    """The listening socket: root and `group` may use it, nobody else."""
    try:
        if not stat.S_ISSOCK(path.lstat().st_mode):
            raise OSError(f"{path} exists and is not a socket")
        path.unlink()  # left by a killed run; the lock file says that no other run is alive
    except FileNotFoundError:
        pass
    s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    old = os.umask(0o177)  # closed to others until the group is set
    try:
        s.bind(str(path))
        if group is not None:
            os.chown(path, -1, grp.getgrnam(group).gr_gid)
            os.chmod(path, 0o660)
        s.listen(MAX_CLIENTS)
        s.setblocking(False)
    except BaseException:
        s.close()
        raise
    finally:
        os.umask(old)
    return s


@dataclass
class Client:
    sock: socket.socket
    seen: float
    data: bytes = b""


class Loop:
    """Runs a `Service`: a control step every `INTERVAL_S`, requests in between. No client can hold it
    up: sockets never block, a client that does not read its answers is dropped, and only a
    bounded amount is read from one before the time is looked at again."""

    def __init__(self, service: Service, listener: socket.socket) -> None:
        self.service = service
        self.listener = listener
        self.stopping = False
        self.selector = selectors.DefaultSelector()
        self.clients: dict[int, Client] = {}
        self.selector.register(listener, selectors.EVENT_READ)
        self._wake_r, self._wake_w = socket.socketpair()
        self._wake_r.setblocking(False)
        self._wake_w.setblocking(False)
        self.selector.register(self._wake_r, selectors.EVENT_READ)

    def stop(self, *_: Any) -> None:
        """End `run` soon; may be called from a signal handler or another thread."""
        self.stopping = True
        try:
            self._wake_w.send(b"x")
        except OSError:
            pass  # already full of wake-ups, or `run` has ended

    def run(self) -> None:
        """Until `stop` is called."""
        try:
            due = self.service.clock()
            ready = False
            while not self.stopping:
                now = self.service.clock()
                if now >= due:
                    self.service.tick()
                    notify("WATCHDOG=1" if ready else "READY=1\nWATCHDOG=1")
                    ready = True
                    due = max(due + INTERVAL_S, now)
                    self._drop_idle(now)
                for key, _ in self.selector.select(max(0.0, due - self.service.clock())):
                    if key.fileobj is self.listener:
                        self._accept()
                    elif key.fd in self.clients:
                        self._serve(self.clients[key.fd])
                    elif key.fileobj is self._wake_r:
                        self._wake_r.recv(64)
        finally:
            for client in list(self.clients.values()):
                self._drop(client)
            self.selector.close()
            self._wake_r.close()
            self._wake_w.close()

    def _accept(self) -> None:
        try:
            sock, _ = self.listener.accept()
        except OSError:
            return
        if len(self.clients) >= MAX_CLIENTS:
            sock.close()
            return
        sock.setblocking(False)
        self.clients[sock.fileno()] = Client(sock, self.service.clock())
        self.selector.register(sock, selectors.EVENT_READ)

    def _drop(self, client: Client) -> None:
        self.clients.pop(client.sock.fileno(), None)
        self.selector.unregister(client.sock)
        client.sock.close()

    def _drop_idle(self, now: float) -> None:
        for client in list(self.clients.values()):
            if now - client.seen > CLIENT_IDLE_S:
                self._drop(client)

    def _serve(self, client: Client) -> None:
        try:
            data = client.sock.recv(4096)
        except BlockingIOError:
            return
        except OSError:
            data = b""
        if not data:
            self._drop(client)
            return
        client.seen = self.service.clock()
        *lines, client.data = (client.data + data).split(b"\n")
        answers = [self._answer(line) for line in lines if line.strip()]
        too_long = len(client.data) > MAX_LINE
        if too_long:
            answers.append({"ok": False, "error": f"a request is at most {MAX_LINE} bytes"})
        if answers:
            out = "".join(json.dumps(a) + "\n" for a in answers).encode("utf-8")
            try:
                sent = client.sock.send(out)
            except OSError:
                sent = 0
            if sent < len(out):
                self._drop(client)
                return
        if too_long:
            self._drop(client)

    def _answer(self, line: bytes) -> dict[str, Any]:
        try:
            request = json.loads(line)
        except (ValueError, RecursionError):
            return {"ok": False, "error": "not a line of JSON"}
        return self.service.handle(request)


class AlreadyRunning(Exception):
    pass


def acquire_lock(state_dir: Path) -> int:
    """The service's lock, held by the returned descriptor until the process ends in any way."""
    state_dir.mkdir(mode=0o755, parents=True, exist_ok=True)
    fd = os.open(state_dir / "lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        os.close(fd)
        raise AlreadyRunning("dasteam-fand is running here (systemctl stop dasteam-fand ends it)") from None
    return fd


def _report(errors: list[str]) -> bool:
    for e in errors:
        log(f"exit rule: {e}")
    return not errors


def run_service(config_path: Path, hw: Hwmon, state_dir: Path) -> int:
    """`dasteam-fand run`. The exit rule applies on every way out, a refused config included."""
    lock = acquire_lock(state_dir)
    try:
        try:
            cfg = load_config(config_path)
        except ConfigError as e:
            log(f"not started: {e}")
            _report(hand_back(hw, outputs_to_release(hw, state_dir, None)))
            return EX_CONFIG
        service = Service(cfg, hw, state_dir)
        listener: socket.socket | None = None
        status = 0
        try:
            service.start()
            listener = bind_socket(cfg.socket_path, cfg.socket_group)
            log(f"profile {service.profile}, {len(service.channels)} channels, socket {cfg.socket_path}")
            loop = Loop(service, listener)
            for s in STOP_SIGNALS:  # for good: a second one must not cut the exit rule short
                signal.signal(s, loop.stop)
            loop.run()
            log("stopping")
        except ConfigError as e:
            log(f"not started: {config_path}: {e}")
            status = EX_CONFIG
        except OSError as e:
            log(f"stopped: {e}")
            status = 1
        finally:
            notify("STOPPING=1")
            if service.channels:
                errors = service.release()
            else:  # it did not get as far as holding an output
                errors = hand_back(hw, outputs_to_release(hw, state_dir, cfg))
            released = _report(errors)
            if listener is not None:
                listener.close()
                cfg.socket_path.unlink(missing_ok=True)
        return status if released else 1
    finally:
        os.close(lock)


def run_release(config_path: Path, hw: Hwmon, state_dir: Path, *, force: bool) -> int:
    """`dasteam-fand release`: the exit rule after a service that could not apply it itself."""
    lock: int | None = None
    try:
        lock = acquire_lock(state_dir)
    except (AlreadyRunning, OSError) as e:
        if not force:  # with --force systemd says that the service has ended
            log(str(e))
            return 1
    try:
        cfg: Config | None = None
        try:
            cfg = load_config(config_path)
        except ConfigError as e:
            log(str(e))
        return 0 if _report(hand_back(hw, outputs_to_release(hw, state_dir, cfg))) else 1
    finally:
        if lock is not None:
            os.close(lock)


# --- Probe ------------------------------------------------------------------------------------

PROBE_LOW = 50.0  # percent: slow enough to hear and measure, fast enough to cool an idle machine
PROBE_SETTLE_S = 6.0
PROBE_START_C = 65.0  # the probe starts only under this temperature ...
PROBE_ABORT_C = 80.0  # ... and ends at once above this one


class ProbeError(Exception):
    pass


Pulse = Callable[[PwmRef, float], None]


def cpu_sensor(hw: Hwmon) -> tuple[str, str | None, int] | None:
    """(chip, label or None, N of tempN_input) of the CPU's package temperature."""
    best: tuple[int, str, str | None, int] | None = None
    for chip, _, d in hw.chips():
        if chip not in ("k10temp", "coretemp", "zenpower", "cpu_thermal"):
            continue
        for no in _numbers(d, r"temp(\d+)_input"):
            try:
                label: str | None = (d / f"temp{no}_label").read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                label = None
            rank = {"tctl": 0, "package id 0": 0, "tdie": 1}.get((label or "").lower(), 2 + no)
            if best is None or rank < best[0]:
                best = (rank, chip, label or None, no)
    return None if best is None else best[1:]


class Prober:
    """Finds the tachometer of each writable pwm: it sets one output at a time to `PROBE_LOW` and then
    to full speed, and the tachometer that follows most is its fan. `pulse(output, duty)` sets the
    duty and waits until the fan has settled; it is a parameter so that tests change a tree of files
    instead of a fan."""

    def __init__(self, hw: Hwmon, pulse: Pulse | None = None, *, sleep: Callable[[float], None] = time.sleep) -> None:
        self.hw = hw
        self.sleep = sleep
        self.pulse: Pulse = pulse or self._pulse
        self.sensor = cpu_sensor(hw)
        self.cancelled = False

    def cancel(self, *_: Any) -> None:
        """End the probe at its next check. A signal handler that raised could cut short the code
        that puts an output back."""
        self.cancelled = True

    def temperature(self) -> float | None:
        if self.sensor is None:
            return None
        chip, _, no = self.sensor
        try:
            temp = self.hw.read_int(self.hw.find(chip) / f"temp{no}_input") / 1000.0
        except OSError:
            return None
        return temp if TEMP_MIN_C <= temp <= TEMP_MAX_C else None

    def check(self, limit: float) -> None:
        if self.cancelled:
            raise ProbeError("interrupted; the fans are as they were")
        temp = self.temperature()
        if temp is None or temp >= limit:
            raise ProbeError("the CPU temperature cannot be read" if temp is None else
                             f"the CPU is at {temp:.0f} C, the probe needs less than {limit:.0f} C")

    def _pulse(self, ref: PwmRef, duty: float) -> None:
        duty_file, mode_file = ref.paths(self.hw)
        self.hw.write_int(mode_file, MODE_MANUAL)
        self.hw.write_int(duty_file, pwm_from_duty(duty))
        for _ in range(int(PROBE_SETTLE_S)):
            self.sleep(1.0)
            self.check(PROBE_ABORT_C)

    def outputs(self) -> list[PwmRef]:
        """The writable outputs of the board, without graphics cards."""
        names = [name for name, _, _ in self.hw.chips()]
        out = []
        for chip, dev, d in self.hw.chips():
            if chip in _GPU_CHIPS:
                continue
            device = dev if names.count(chip) > 1 else None
            for no in _numbers(d, r"pwm(\d+)"):
                ref = PwmRef(f"{chip}-pwm{no}", chip, device, no)
                if _controllable(self.hw, ref):
                    out.append(ref)
        return out

    def tachometers(self, ref: PwmRef) -> dict[int, int]:
        d = self.hw.find(ref.chip, ref.device)
        out = {}
        for no in _numbers(d, r"fan(\d+)_input"):
            try:
                out[no] = self.hw.read_int(d / f"fan{no}_input")
            except OSError:
                continue
        return out

    def probe_one(self, ref: PwmRef) -> int | None:
        """The tachometer of `ref`, or None. The output is as it was afterwards, whatever happens;
        if it cannot be put back it stays at full speed."""
        duty_file, mode_file = ref.paths(self.hw)
        duty, mode = self.hw.read_int(duty_file), self.hw.read_int(mode_file)
        try:
            self.pulse(ref, PROBE_LOW)
            low = self.tachometers(ref)
            self.pulse(ref, 100.0)
            high = self.tachometers(ref)
        finally:
            if mode == MODE_MANUAL:
                try:
                    self.hw.write_int(mode_file, MODE_MANUAL)
                    self.hw.write_int(duty_file, duty)
                except OSError:
                    ref.set_full(self.hw)
                    raise
            else:
                _report(hand_back(self.hw, [(ref, mode)]))
        rise = {no: high[no] - low[no] for no in high if no in low}
        best = max(rise, key=lambda no: rise[no], default=None)
        # Fans wander by a few percent; from half to full duty a fan gains far more than this.
        return best if best is not None and rise[best] >= max(100, 0.15 * high[best]) else None

    def run(self) -> dict[PwmRef, int | None]:
        self.check(PROBE_START_C)
        out: dict[PwmRef, int | None] = {}
        for ref in self.outputs():
            out[ref] = self.probe_one(ref)
            fan = out[ref]
            log(f"{ref.chip} pwm{ref.pwm}: " + (f"fan{fan}" if fan is not None else "no fan follows it"))
            self.check(PROBE_START_C + 10)
        return out


def list_chips(hw: Hwmon) -> list[str]:
    """One line per chip: its temperatures, fans and pwms."""
    out = []
    for chip, dev, d in hw.chips():
        parts = []
        for kind, pattern in (("temp", r"temp(\d+)_input"), ("fan", r"fan(\d+)_input"), ("pwm", r"pwm(\d+)")):
            for no in _numbers(d, pattern):
                suffix = "" if kind == "pwm" else "_input"
                try:
                    value = hw.read_int(d / f"{kind}{no}{suffix}")
                except OSError:
                    continue
                if kind == "temp":
                    parts.append(f"temp{no}={value / 1000:.0f}C")
                elif kind == "fan":
                    parts.append(f"fan{no}={value}rpm")
                else:
                    ro = "" if hw.writable(d / f"pwm{no}") else ",read-only"
                    parts.append(f"pwm{no}={value}/255{ro}")
        out.append(f"{chip} ({dev or 'no device'}): {' '.join(parts) or 'nothing to read'}")
    return out


def render_config(hw: Hwmon, found: dict[PwmRef, int | None], sensor: tuple[str, str | None, int],
                  group: str | None) -> str:
    """A first config for this machine, to be read by its owner before the service starts."""
    chip, label, no = sensor
    q = json.dumps  # a JSON string is a TOML basic string
    lines = [
        "# dasteam-fand (docs/fans.md). Root owns this file: its limits hold for every request.",
        f'profile = "{DEFAULT_PROFILE}"  # quiet, balanced, cool or firmware',
        "",
        "[socket]",
        f"path = {q(str(DEFAULT_SOCKET))}",
        f"group = {q(group)}  # may use the socket" if group else '# group = "..."  # may use the socket; now only root',
        "",
        "[temperature]",
        f"chip = {q(chip)}",
        f"label = {q(label)}" if label else f"input = {no}",
        "",
        "[limits]",
        f"hot_c = {DEFAULT_HOT_C:g}  # full speed when the CPU stays here ...",
        f"hot_after_s = {DEFAULT_HOT_AFTER_S:g}  # ... this long",
        f"critical_over_c = {DEFAULT_CRITICAL_OVER_C:g}  # full speed at once this far above hot_c",
        f"hold_max_s = {DEFAULT_HOLD_MAX_S:g}",
    ]
    controlled: set[tuple[str, str | None, int | None]] = set()
    used: set[str] = set()

    def name_for(chip: str, fan: int) -> str:
        """`fanN`, or with the chip's name when another chip has that number too."""
        base = re.sub(r"[^A-Za-z0-9_.-]", "-", chip)[:20]
        options = [f"fan{fan}", f"{base}-fan{fan}", *(f"{base}-fan{fan}-{i}" for i in range(2, 100))]
        name = next(n for n in options if n not in used)
        used.add(name)
        return name

    for ref, fan in found.items():
        if fan is None:
            lines += ["", f"# {ref.chip} pwm{ref.pwm}: no fan followed it"]
            continue
        controlled.add((ref.chip, ref.device, fan))
        lines += ["", "[[channels]]", f"name = {q(name_for(ref.chip, fan))}", f"chip = {q(ref.chip)}"]
        if ref.device:
            lines.append(f"device = {q(ref.device)}")
        lines += [f"pwm = {ref.pwm}", f"fan = {fan}",
                  "floor = 35  # percent; the lowest duty at which this fan surely turns"]
        try:
            mode = hw.read_int(ref.paths(hw)[1])
        except OSError:
            mode = MODE_MANUAL
        lines.append(f"firmware_mode = {mode}" if is_firmware_mode(mode) else
                     "# firmware_mode = ...  # not known: it was in manual mode at the probe")
    names = [name for name, _, _ in hw.chips()]
    for name, dev, d in hw.chips():
        device = dev if names.count(name) > 1 else None
        for fan in _numbers(d, r"fan(\d+)_input"):
            try:
                turning = hw.read_int(d / f"fan{fan}_input") > 0
            except OSError:
                turning = False
            if name in _GPU_CHIPS or not turning or (name, device, fan) in controlled:
                continue
            lines += ["", "[[channels]]  # watched only", f"name = {q(name_for(name, fan))}", f"chip = {q(name)}"]
            if device:
                lines.append(f"device = {q(device)}")
            pwm = d / f"pwm{fan}"
            if pwm.exists() and not hw.writable(pwm):
                lines += [f"pwm = {fan}  # read-only; taken to be this fan's by its number", "floor = 35"]
            lines.append(f"fan = {fan}")
    lines += ["", "[profiles]  # [CPU temperature in C, duty in percent]"]
    for profile, points in DEFAULT_PROFILES.items():
        lines.append(f"{profile} = [{', '.join(f'[{t:g}, {d:g}]' for t, d in points)}]")
    return "\n".join(lines) + "\n"


def run_probe(config_path: Path, hw: Hwmon, state_dir: Path, *, group: str | None, prober: Prober) -> int:
    """`dasteam-fand probe`: audible, so only its owner starts it. Writes the config if there is none,
    else prints it."""
    for line in list_chips(hw):
        print(line)
    if prober.sensor is None:
        log("no CPU temperature here: nothing to control fans by")
        return EX_UNAVAILABLE
    lock = acquire_lock(state_dir)  # two controllers would disturb each other
    try:
        text = render_config(hw, prober.run(), prober.sensor, group)
    finally:
        os.close(lock)
    parse_config(text)
    try:
        config_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(config_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
    except FileExistsError:
        print(f"\n{config_path} exists and is unchanged; the probe found:\n\n{text}", end="")
        return 0
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
    print(f"wrote {config_path}: read it, then start the service")
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="dasteam-fand", description="fan monitor and control service (docs/fans.md)")
    p.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    p.add_argument("--hwmon-root", type=Path, default=DEFAULT_HWMON_ROOT)
    p.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("run", help="run the service (systemd does this)")
    pr = sub.add_parser("release", help="full speed, then hand the fans back to the board")
    pr.add_argument("--force", action="store_true", help="although a service seems to be running")
    pp = sub.add_parser("probe", help="find each pwm's fan by changing fan speeds (audible), and write a config")
    pp.add_argument("--group", help="group that may use the socket")
    args = p.parse_args(argv)
    hw = Hwmon(args.hwmon_root)
    try:
        if args.cmd == "run":
            return run_service(args.config, hw, args.state_dir)
        if args.cmd == "release":
            return run_release(args.config, hw, args.state_dir, force=args.force)
        prober = Prober(hw)
        for s in STOP_SIGNALS:
            signal.signal(s, prober.cancel)
        return run_probe(args.config, hw, args.state_dir, group=args.group, prober=prober)
    except (AlreadyRunning, ProbeError, ConfigError, OSError) as e:
        log(str(e))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
