# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Linux hwmon temperature and fan sampling with bounded compact history.

Reads `/sys/class/hwmon` directly using only the Python standard library. On
macOS, containers, or hosts with no usable sensors, sampling returns ``None``
and no thermal state is published.
"""

from __future__ import annotations

from collections import deque
import math
from pathlib import Path
import re
import time
from typing import Any

DEFAULT_HWMON_ROOT = Path("/sys/class/hwmon")
DEFAULT_SAMPLE_INTERVAL_S = 10.0

# Temperature plausibility bounds (Celsius) to reject dead 0 C and open-circuit
# nonsense readings reported by some motherboard monitoring chips.
TEMP_MIN_C = 1.0
TEMP_MAX_C = 150.0
FAN_MAX_RPM = 20000

# Generic Linux thermal driver names and label patterns (no host-specific names).
_CPU_CHIP_TOKENS = ("coretemp", "k10temp", "zenpower", "cpu_thermal", "cpu")
_GPU_CHIP_TOKENS = ("amdgpu", "nouveau", "radeon", "i915", "xe", "gpu", "nvidia")
_IGNORED_TEMP_LABEL_TOKENS = ("aux", "pch", "systin", "cputin", "thermistor", "tsi", "dimm", "spd", "nvme")

_NUM_RE = re.compile(r"(\d+)")


def _natural_key(text: str) -> list[int | str]:
    return [int(part) if part.isdigit() else part.lower() for part in _NUM_RE.split(text)]


def _read_text(path: Path) -> str | None:
    try:
        return path.read_text(encoding="utf-8", errors="ignore").strip()
    except OSError:
        return None


def _read_int(path: Path) -> int | None:
    raw = _read_text(path)
    if not raw:
        return None
    try:
        return int(raw)
    except ValueError:
        return None


def _valid_temp_c(millideg: int | None) -> float | None:
    if millideg is None:
        return None
    c = millideg / 1000.0
    if not (TEMP_MIN_C <= c <= TEMP_MAX_C):
        return None
    return c


def _cpu_priority(chip: str, label: str, index: int) -> int | None:
    lbl = label.lower()
    if any(tok in lbl for tok in _IGNORED_TEMP_LABEL_TOKENS):
        return None
    if lbl in ("package id 0", "tctl", "tdie"):
        return 1
    if "package id" in lbl or lbl == "core 0":
        return 2
    if any(tok in chip for tok in _CPU_CHIP_TOKENS):
        if "tccd" in lbl:
            return 4
        if index == 1:
            return 3
    return None


def _gpu_priority(chip: str, label: str, index: int) -> int | None:
    lbl = label.lower()
    is_gpu_chip = any(tok in chip for tok in _GPU_CHIP_TOKENS)
    if lbl == "edge" and is_gpu_chip:
        return 1
    if lbl == "junction" and is_gpu_chip:
        return 2
    if lbl == "gpu" or (lbl == "edge" and not is_gpu_chip):
        return 3
    if is_gpu_chip and index == 1:
        return 4
    return None


def _fan_display_name(chip: str, fan_stem: str, label: str) -> str:
    clean = label.strip()
    if clean:
        return clean[:20]
    return fan_stem


def read_thermal_sample(hwmon_root: str | Path = DEFAULT_HWMON_ROOT) -> dict[str, Any] | None:
    """Read one thermal snapshot from ``hwmon_root``.

    Returns a dict with optional integer keys ``cpu`` (C), ``gpu`` (C), and
    ``fans`` (``{name: rpm}`` for non-negative valid fan inputs). Returns
    ``None`` when ``hwmon_root`` does not exist or yields no valid sensors.
    """
    root = Path(hwmon_root)
    try:
        entries = sorted(root.iterdir(), key=lambda p: _natural_key(p.name))
    except OSError:
        return None

    cpu_best: tuple[int, int, str, float] | None = None
    gpu_best: tuple[int, int, str, float] | None = None
    raw_fans: list[tuple[str, str, int]] = []  # (chip, fan_name, rpm)

    for dev in entries:
        if not dev.name.startswith("hwmon"):
            continue
        try:
            if not dev.is_dir():
                continue
        except OSError:
            continue
        chip = (_read_text(dev / "name") or dev.name).lower()
        try:
            files = list(dev.iterdir())
        except OSError:
            continue

        temp_inputs: list[tuple[int, Path]] = []
        fan_inputs: list[tuple[int, str, Path]] = []
        for f in files:
            m_temp = re.fullmatch(r"temp(\d+)_input", f.name)
            if m_temp:
                temp_inputs.append((int(m_temp.group(1)), f))
                continue
            m_fan = re.fullmatch(r"fan(\d+)_input", f.name)
            if m_fan:
                fan_inputs.append((int(m_fan.group(1)), f"fan{m_fan.group(1)}", f))

        for idx, path in sorted(temp_inputs):
            temp_c = _valid_temp_c(_read_int(path))
            if temp_c is None:
                continue
            label = _read_text(dev / f"temp{idx}_label") or ""
            cp = _cpu_priority(chip, label, idx)
            if cp is not None:
                cand = (cp, idx, chip, temp_c)
                if cpu_best is None or cand[:2] < cpu_best[:2]:
                    cpu_best = cand
            gp = _gpu_priority(chip, label, idx)
            if gp is not None:
                cand = (gp, idx, chip, temp_c)
                if gpu_best is None or cand[:2] < gpu_best[:2]:
                    gpu_best = cand

        for idx, stem, path in sorted(fan_inputs):
            rpm = _read_int(path)
            if rpm is None or rpm < 0 or rpm > FAN_MAX_RPM:
                continue
            label = _read_text(dev / f"{stem}_label") or ""
            name = _fan_display_name(chip, stem, label)
            raw_fans.append((chip, name, rpm))

    # Disambiguate colliding fan names across distinct chips.
    name_chips: dict[str, set[str]] = {}
    for chip, name, _rpm in raw_fans:
        name_chips.setdefault(name, set()).add(chip)
    fans: dict[str, int] = {}
    for chip, name, rpm in sorted(raw_fans, key=lambda item: _natural_key(f"{item[1]}")):
        key = f"{chip}/{name}" if len(name_chips[name]) > 1 else name
        fans[key] = rpm

    if cpu_best is None and gpu_best is None and not any(v > 0 for v in fans.values()):
        return None

    out: dict[str, Any] = {}
    if cpu_best is not None:
        out["cpu"] = int(round(cpu_best[3]))
    if gpu_best is not None:
        out["gpu"] = int(round(gpu_best[3]))
    if fans:
        out["fans"] = fans
    return out


class _WindowBuffer:
    """Fixed-step rolling mean ring buffer for one thermal history window."""

    def __init__(self, step_s: int, slots: int) -> None:
        self.step_s = step_s
        self.slots = slots
        self._cur_step: int | None = None
        self._cur: dict[str, list[float]] = {}  # key -> [sum, count]
        self._ring: deque[tuple[int, dict[str, int]]] = deque(maxlen=slots)

    def _accumulate(self, key: str, value: float) -> None:
        acc = self._cur.get(key)
        if acc is None:
            self._cur[key] = [value, 1.0]
        else:
            acc[0] += value
            acc[1] += 1.0

    def _flush_current(self) -> None:
        if self._cur_step is None or not self._cur:
            return
        bucket = {k: int(round(s / n)) for k, (s, n) in self._cur.items() if n > 0}
        if bucket:
            self._ring.append((self._cur_step, bucket))
        self._cur = {}

    def add(self, now: float, cpu: int | None, gpu: int | None, fans: dict[str, int], load_pct: int | None,
            duty: dict[str, float] | None = None) -> None:
        step = int(now // self.step_s)
        if self._cur_step is None:
            self._cur_step = step
        elif step > self._cur_step:
            self._flush_current()
            self._cur_step = step
        elif step < self._cur_step:
            return

        if cpu is not None:
            self._accumulate("cpu", float(cpu))
        if gpu is not None:
            self._accumulate("gpu", float(gpu))
        if load_pct is not None:
            self._accumulate("load", float(max(0, min(100, load_pct))))
        for name, rpm in fans.items():
            self._accumulate(f"fan:{name}", float(rpm))
        for name, pct in (duty or {}).items():
            self._accumulate(f"duty:{name}", float(pct))

    def snapshot(self, now: float) -> dict[str, Any] | None:
        """Return compact columnar JSON dict for this window, or ``None`` if empty."""
        cur_step = int(now // self.step_s)
        min_step = cur_step - self.slots + 1

        # Include closed buckets plus the active in-progress bucket so newly
        # started workers show curves immediately without waiting a full step.
        buckets: list[tuple[int, dict[str, int]]] = [(s, b) for s, b in self._ring if s >= min_step]
        if self._cur_step is not None and self._cur_step >= min_step and self._cur:
            cur_vals = {k: int(round(s / n)) for k, (s, n) in self._cur.items() if n > 0}
            if cur_vals:
                buckets.append((self._cur_step, cur_vals))

        if not buckets:
            return None

        first_step = buckets[0][0]
        last_step = max(buckets[-1][0], first_step)
        by_step = {s: b for s, b in buckets}
        steps = range(first_step, last_step + 1)

        has_cpu = any("cpu" in b for _, b in buckets)
        has_gpu = any("gpu" in b for _, b in buckets)
        has_load = any("load" in b for _, b in buckets)

        # Keep only fans that spun (> 0 rpm) at least once in this window.
        spinning_fans = sorted(
            {
                k[4:]
                for _, b in buckets
                for k, v in b.items()
                if k.startswith("fan:") and v > 0
            },
            key=_natural_key,
        )

        # A channel of the fan service keeps its curve at 0 %, which is a fan told to stand still.
        channels = sorted({k[5:] for _, b in buckets for k in b if k.startswith("duty:")}, key=_natural_key)

        if not has_cpu and not has_gpu and not spinning_fans:
            return None

        out: dict[str, Any] = {
            "step": self.step_s,
            "t0": first_step * self.step_s,
        }
        if has_cpu:
            out["cpu"] = [by_step.get(s, {}).get("cpu") for s in steps]
        if has_gpu:
            out["gpu"] = [by_step.get(s, {}).get("gpu") for s in steps]
        if spinning_fans:
            out["fans"] = {
                name: [by_step.get(s, {}).get(f"fan:{name}") for s in steps]
                for name in spinning_fans
            }
        if channels:
            out["duty"] = {
                name: [by_step.get(s, {}).get(f"duty:{name}") for s in steps]
                for name in channels
            }
        if has_load:
            out["load"] = [by_step.get(s, {}).get("load") for s in steps]
        return out

    def load(self, data: Any, now: float) -> bool:
        """Seed this buffer from a compact columnar window snapshot.

        Validates all fields before mutating the buffer and drops slots outside
        ``[cur_step - self.slots + 1, cur_step]``. Returns ``True`` when at
        least one bucket was loaded.
        """
        if not isinstance(data, dict):
            return False
        step = data.get("step")
        if type(step) is not int or step != self.step_s:
            return False
        t0 = data.get("t0")
        if isinstance(t0, bool) or not isinstance(t0, (int, float)) or not math.isfinite(t0) or t0 < 0:
            return False

        def _valid_series(val: Any) -> list[int | None] | None:
            if not isinstance(val, list):
                return None
            for item in val:
                if item is not None and type(item) is not int:
                    return None
            return val

        series_lengths: set[int] = set()
        cpu_vals: list[int | None] | None = None
        gpu_vals: list[int | None] | None = None
        load_vals: list[int | None] | None = None
        named: dict[str, dict[str, list[int | None]]] = {}  # by the prefix of the bucket's keys

        if "cpu" in data and data["cpu"] is not None:
            cpu_vals = _valid_series(data["cpu"])
            if cpu_vals is None:
                return False
            series_lengths.add(len(cpu_vals))
        if "gpu" in data and data["gpu"] is not None:
            gpu_vals = _valid_series(data["gpu"])
            if gpu_vals is None:
                return False
            series_lengths.add(len(gpu_vals))
        if "load" in data and data["load"] is not None:
            load_vals = _valid_series(data["load"])
            if load_vals is None:
                return False
            series_lengths.add(len(load_vals))
        for key, prefix in (("fans", "fan"), ("duty", "duty")):
            raw = data.get(key)
            if raw is None:
                continue
            if not isinstance(raw, dict):
                return False
            named[prefix] = {}
            for name, vals in raw.items():
                if not isinstance(name, str) or not name:
                    return False
                parsed = _valid_series(vals)
                if parsed is None:
                    return False
                named[prefix][name] = parsed
                series_lengths.add(len(parsed))

        if len(series_lengths) != 1:
            return False
        n = next(iter(series_lengths))
        if n <= 0:
            return False

        first_step = int(t0 // self.step_s)
        cur_step = int(now // self.step_s)
        min_step = cur_step - self.slots + 1

        loaded: list[tuple[int, dict[str, int]]] = []
        for i in range(n):
            s = first_step + i
            if s < min_step or s > cur_step:
                continue
            bucket: dict[str, int] = {}
            if cpu_vals is not None and cpu_vals[i] is not None:
                bucket["cpu"] = cpu_vals[i]
            if gpu_vals is not None and gpu_vals[i] is not None:
                bucket["gpu"] = gpu_vals[i]
            if load_vals is not None and load_vals[i] is not None:
                bucket["load"] = max(0, min(100, load_vals[i]))
            for prefix, series in named.items():
                for name, vals in series.items():
                    if vals[i] is not None:
                        bucket[f"{prefix}:{name}"] = vals[i]
            if bucket:
                loaded.append((s, bucket))

        if not loaded:
            return False

        self._ring.clear()
        self._cur_step = None
        self._cur = {}
        if loaded[-1][0] == cur_step:
            for s, bucket in loaded[:-1]:
                self._ring.append((s, bucket))
            self._cur_step = cur_step
            self._cur = {k: [float(v), 1.0] for k, v in loaded[-1][1].items()}
        else:
            for s, bucket in loaded:
                self._ring.append((s, bucket))
        return True


class ThermalHistory:
    """Bounded 1 h (60s x 60) and 24 h (900s x 96) thermal & fan ring buffer."""

    H1_STEP_S = 60
    H1_SLOTS = 60
    H24_STEP_S = 900
    H24_SLOTS = 96

    def __init__(
        self,
        hwmon_root: str | Path = DEFAULT_HWMON_ROOT,
        *,
        sample_interval_s: float = DEFAULT_SAMPLE_INTERVAL_S,
    ) -> None:
        self.hwmon_root = Path(hwmon_root)
        self.sample_interval_s = sample_interval_s
        self._last_sample_t: float | None = None
        self._last_payload: dict[str, Any] | None = None
        self._has_sensors: bool | None = None
        self._h1 = _WindowBuffer(self.H1_STEP_S, self.H1_SLOTS)
        self._h24 = _WindowBuffer(self.H24_STEP_S, self.H24_SLOTS)

    @classmethod
    def from_payload(
        cls,
        payload: Any,
        now: float | None = None,
        hwmon_root: str | Path = DEFAULT_HWMON_ROOT,
        *,
        sample_interval_s: float = DEFAULT_SAMPLE_INTERVAL_S,
    ) -> ThermalHistory:
        """Build a ``ThermalHistory`` seeded from a previously published payload.

        Drops slots older than each ring's window (relative to ``now``) and
        returns an empty ``ThermalHistory`` on missing or malformed input.
        """
        hist = cls(hwmon_root=hwmon_root, sample_interval_s=sample_interval_s)
        if not isinstance(payload, dict):
            return hist
        ts = time.time() if now is None else float(now)
        if not math.isfinite(ts):
            return hist
        hist._h1.load(payload.get("h1"), ts)
        hist._h24.load(payload.get("h24"), ts)
        return hist

    def snapshot(self, now: float | None = None) -> dict[str, Any] | None:
        """Return compact columnar window snapshots for ``h1``/``h24``, or ``None`` if empty."""
        ts = time.time() if now is None else float(now)
        h1 = self._h1.snapshot(ts)
        h24 = self._h24.snapshot(ts)
        if h1 is None and h24 is None:
            return None
        out: dict[str, Any] = {}
        if h1 is not None:
            out["h1"] = h1
        if h24 is not None:
            out["h24"] = h24
        return out

    def record(
        self,
        now: float | None = None,
        load_pct: float | None = None,
        sample: dict[str, Any] | None = None,
        duty: dict[str, float] | None = None,
    ) -> dict[str, Any] | None:
        """Sample sensors (rate-limited) and return compact JSON state, or ``None``.

        ``duty`` is each fan channel's duty in percent now, from the fan service where one runs.
        Callers can pass an explicit ``sample`` for testing.
        """
        ts = time.time() if now is None else float(now)
        if sample is None and self._last_sample_t is not None and (ts - self._last_sample_t) < self.sample_interval_s:
            return self._last_payload

        data = read_thermal_sample(self.hwmon_root) if sample is None else sample
        self._last_sample_t = ts
        if not data:
            if self._has_sensors is None:
                self._has_sensors = False
            return self._last_payload

        cpu = data.get("cpu")
        gpu = data.get("gpu")
        fans = data.get("fans") or {}
        load_int = None if load_pct is None else int(round(max(0.0, min(100.0, float(load_pct)))))

        self._has_sensors = True
        self._h1.add(ts, cpu, gpu, fans, load_int, duty)
        self._h24.add(ts, cpu, gpu, fans, load_int, duty)

        h1 = self._h1.snapshot(ts)
        h24 = self._h24.snapshot(ts)
        if h1 is None and h24 is None:
            self._last_payload = None
            return None

        live_fans = {k: v for k, v in sorted(fans.items(), key=lambda kv: _natural_key(kv[0])) if v > 0}
        now_summary: dict[str, Any] = {}
        if cpu is not None:
            now_summary["cpu"] = int(cpu)
        if gpu is not None:
            now_summary["gpu"] = int(gpu)
        if live_fans:
            now_summary["fans"] = live_fans
        if load_int is not None:
            now_summary["load"] = load_int

        payload: dict[str, Any] = {"t": int(round(ts)), "now": now_summary}
        if h1 is not None:
            payload["h1"] = h1
        if h24 is not None:
            payload["h24"] = h24
        self._last_payload = payload
        return payload
