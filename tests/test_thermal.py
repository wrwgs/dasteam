# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest

from dasteam.platform.thermal import ThermalHistory, read_thermal_sample
from dasteam.queue.worker import QueueWorker, worker_state_key
from dasteam.tui.snapshot import remote_machines


def _write_chip(root: Path, hwmon_name: str, chip_name: str, files: dict[str, str | int]) -> Path:
    d = root / hwmon_name
    d.mkdir(parents=True, exist_ok=True)
    (d / "name").write_text(f"{chip_name}\n", encoding="utf-8")
    for k, v in files.items():
        (d / k).write_text(f"{v}\n", encoding="utf-8")
    return d


class ThermalParserTests(unittest.TestCase):
    def test_missing_hwmon_root_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            self.assertIsNone(read_thermal_sample(Path(td) / "does-not-exist"))

    def test_cpu_gpu_and_fans_selected_and_nonsense_filtered(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            # Network adapter & NVMe should not be picked as CPU or GPU
            _write_chip(root, "hwmon0", "r8169_0_a00:00", {"temp1_input": 62500})
            _write_chip(root, "hwmon1", "nvme", {
                "temp1_label": "Composite", "temp1_input": 41850,
            })
            # CPU thermal chip with Tctl + CCDs
            _write_chip(root, "hwmon2", "k10temp", {
                "temp1_label": "Tctl", "temp1_input": 89750,
                "temp3_label": "Tccd1", "temp3_input": 87000,
            })
            # GPU chip with edge sensor
            _write_chip(root, "hwmon3", "amdgpu", {
                "temp1_label": "edge", "temp1_input": 51000,
            })
            # Super-I/O chip with dead 0 C, nonsense 255 C, AUX/PCH, and empty fan headers
            _write_chip(root, "hwmon4", "superio", {
                "temp1_label": "PCH_TEMP", "temp1_input": 0,
                "temp2_label": "AUXTIN0", "temp2_input": 127000,
                "temp3_label": "SYSTIN", "temp3_input": 255000,
                "temp4_label": "Package id 0", "temp4_input": -1000,
                "fan1_input": 1518,
                "fan2_input": 0,
                "fan3_input": 0,
                "fan15_input": 1382,
                "fan16_input": 1417,
                "fan17_input": 99999,  # implausible RPM
            })

            sample = read_thermal_sample(root)
            self.assertIsNotNone(sample)
            assert sample is not None
            self.assertEqual(sample["cpu"], 90)
            self.assertEqual(sample["gpu"], 51)
            self.assertEqual(sample["fans"]["fan1"], 1518)
            self.assertEqual(sample["fans"]["fan15"], 1382)
            self.assertEqual(sample["fans"]["fan16"], 1417)
            self.assertNotIn("fan17", sample["fans"])

    def test_intel_package_id_preferred(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _write_chip(root, "hwmon0", "coretemp", {
                "temp1_label": "Package id 0", "temp1_input": 64400,
                "temp2_label": "Core 0", "temp2_input": 60000,
            })
            sample = read_thermal_sample(root)
            self.assertEqual(sample, {"cpu": 64})

    def test_all_dead_or_zero_sensors_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _write_chip(root, "hwmon0", "superio", {
                "temp1_label": "PCH", "temp1_input": 0,
                "temp2_label": "AUXTIN", "temp2_input": 255000,
                "fan1_input": 0,
                "fan2_input": 0,
            })
            self.assertIsNone(read_thermal_sample(root))

    def test_colliding_fan_names_disambiguated(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            _write_chip(root, "hwmon0", "chipa", {"fan1_input": 1000})
            _write_chip(root, "hwmon1", "chipb", {"fan1_input": 1200})
            sample = read_thermal_sample(root)
            assert sample is not None
            self.assertEqual(sample["fans"], {"chipa/fan1": 1000, "chipb/fan1": 1200})


class ThermalHistoryTests(unittest.TestCase):
    def test_no_sensors_returns_none(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            hist = ThermalHistory(Path(td) / "missing")
            self.assertIsNone(hist.record(now=1_700_000_000.0, load_pct=25.0))

    def test_empty_fan_headers_omitted_and_idle_stop_preserved(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        t0 = 1_700_000_040.0
        hist.record(now=t0, load_pct=80.0, sample={"cpu": 75, "fans": {"fan1": 1200, "fan2": 0}})
        out = hist.record(now=t0 + 60.0, load_pct=10.0, sample={"cpu": 40, "fans": {"fan1": 0, "fan2": 0}})
        assert out is not None
        self.assertEqual(out["h1"]["fans"], {"fan1": [1200, 0]})
        # Live summary omits 0 rpm fans.
        self.assertNotIn("fans", out["now"])

    def test_full_windows_bounded_and_compact(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        base = 1_700_000_000.0
        # Populate > 24 h of samples (every 15 min) + final 1 h (every 1 min)
        for i in range(105):
            ts = base + i * 900.0
            sample = {
                "cpu": 45 + (i % 45),
                "gpu": 38 + (i % 20),
                "fans": {"fan1": 800 + (i % 700), "fan2": 0, "fan15": 900 + (i % 500), "fan16": 950 + (i % 450)},
            }
            hist.record(now=ts, load_pct=(i * 7) % 100, sample=sample)
        end_24h = base + 104 * 900.0
        for m in range(1, 70):
            ts = end_24h + m * 60.0
            sample = {
                "cpu": 50 + (m % 40),
                "gpu": 40 + (m % 15),
                "fans": {"fan1": 1000 + (m % 500), "fan2": 0, "fan15": 1050 + (m % 350), "fan16": 1100 + (m % 300)},
            }
            payload = hist.record(now=ts, load_pct=(m * 3) % 100, sample=sample)

        assert payload is not None
        self.assertLessEqual(len(payload["h1"]["cpu"]), ThermalHistory.H1_SLOTS)
        self.assertEqual(len(payload["h1"]["cpu"]), ThermalHistory.H1_SLOTS)
        self.assertLessEqual(len(payload["h24"]["cpu"]), ThermalHistory.H24_SLOTS)
        self.assertEqual(len(payload["h24"]["cpu"]), ThermalHistory.H24_SLOTS)
        self.assertNotIn("fan2", payload["h1"]["fans"])
        self.assertNotIn("fan2", payload["h24"]["fans"])

        encoded = json.dumps(payload, separators=(",", ":"))
        self.assertLess(len(encoded), 6000)

    def test_snapshot_remote_machines_forwards_thermal_only_online(self) -> None:
        now = 1_700_000_000.0
        thermal = {"t": int(now), "now": {"cpu": 70}, "h1": {"step": 60, "t0": int(now), "cpu": [70]}}
        lt = {"workers": {"box1": {"cpu_meas": 2.0}}}
        states = {
            "box1": ({"host": "box1", "thermal": thermal}, now),
            "box2": ({"host": "box2", "thermal": thermal}, now - 600.0),
        }
        rows = {m["name"]: m for m in remote_machines(lt, states, "default", now)}
        self.assertEqual(rows["box1"]["thermal"], thermal)
        self.assertNotIn("thermal", rows["box2"])

    def test_from_payload_roundtrip_preserves_snapshot(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        base = 1_700_000_100.0
        for i in range(5):
            ts = base + i * 900.0
            hist.record(
                now=ts,
                load_pct=20 + i * 10,
                sample={"cpu": 50 + i, "gpu": 40 + i, "fans": {"fan1": 1000 + i * 100, "fan2": 0}},
            )
        end = base + 4 * 900.0
        for m in range(1, 5):
            ts = end + m * 60.0
            payload = hist.record(
                now=ts,
                load_pct=30 + m * 5,
                sample={"cpu": 60 + m, "gpu": 45 + m, "fans": {"fan1": 1200 + m * 50, "fan2": 0}},
            )
        assert payload is not None
        now = end + 4 * 60.0
        expected = hist.snapshot(now=now)
        assert expected is not None

        seeded = ThermalHistory.from_payload(payload, now=now, hwmon_root=Path("/nonexistent"), sample_interval_s=0.0)
        self.assertEqual(seeded.snapshot(now=now), expected)

    def test_from_payload_drops_stale_slots(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        t0 = 1_700_000_400.0  # aligned to 60s
        for i in range(10):
            payload = hist.record(now=t0 + i * 60.0, load_pct=50, sample={"cpu": 60 + i})
        assert payload is not None

        # Advance 55 minutes past the last sample: only the newest 5 slots remain in h1.
        later = t0 + 9 * 60.0 + 55 * 60.0
        seeded = ThermalHistory.from_payload(payload, now=later, hwmon_root=Path("/nonexistent"))
        snap = seeded.snapshot(now=later)
        assert snap is not None
        self.assertEqual(snap["h1"]["cpu"], [65, 66, 67, 68, 69])
        self.assertIn("h24", snap)

        # Advance 25 hours past the last sample: both h1 and h24 are completely dropped.
        much_later = t0 + 25 * 3600.0
        empty = ThermalHistory.from_payload(payload, now=much_later, hwmon_root=Path("/nonexistent"))
        self.assertIsNone(empty.snapshot(now=much_later))

    def test_from_payload_merges_with_new_sample_in_same_bucket(self) -> None:
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        t0 = 1_700_000_400.0
        payload = hist.record(now=t0, load_pct=20, sample={"cpu": 60})
        assert payload is not None

        seeded = ThermalHistory.from_payload(payload, now=t0, hwmon_root=Path("/nonexistent"), sample_interval_s=0.0)
        updated = seeded.record(now=t0 + 10.0, load_pct=40, sample={"cpu": 80})
        assert updated is not None
        self.assertEqual(updated["h1"]["cpu"], [70])
        self.assertEqual(updated["h1"]["load"], [30])

    def test_from_payload_malformed_returns_empty(self) -> None:
        now = 1_700_000_400.0
        bad_payloads = [
            None,
            "not-a-dict",
            123,
            [],
            {},
            {"h1": None, "h24": "bad"},
            {"h1": {"step": 30, "t0": int(now), "cpu": [50]}},  # wrong step
            {"h1": {"step": True, "t0": int(now), "cpu": [50]}},  # bool step
            {"h1": {"step": 60, "t0": "bad", "cpu": [50]}},  # bad t0
            {"h1": {"step": 60, "t0": -60, "cpu": [50]}},  # negative t0
            {"h1": {"step": 60, "t0": int(now), "cpu": [50], "gpu": [40, 41]}},  # mismatched lengths
            {"h1": {"step": 60, "t0": int(now), "cpu": ["hot"]}},  # bad element type
            {"h1": {"step": 60, "t0": int(now), "cpu": [True]}},  # bool element
            {"h1": {"step": 60, "t0": int(now), "fans": {"fan1": [1000, 1100]}, "cpu": [50]}},  # fan mismatch
            {"h1": {"step": 60, "t0": int(now), "fans": "not-a-dict"}},  # bad fans
            {"h1": {"step": 60, "t0": int(now), "cpu": []}},  # empty series
            {"h1": {"step": 60, "t0": int(now)}},  # no series
            {"h1": {"step": 60, "t0": int(now) + 3600, "cpu": [50]}},  # future slots dropped
        ]
        for bad in bad_payloads:
            hist = ThermalHistory.from_payload(bad, now=now, hwmon_root=Path("/nonexistent"))
            self.assertIsNone(hist.snapshot(now=now), f"expected empty for {bad!r}")

    def test_worker_startup_seeds_thermal_history_and_handles_errors(self) -> None:
        now = time.time()
        hist = ThermalHistory(Path("/nonexistent"), sample_interval_s=0.0)
        payload = hist.record(now=now, load_pct=30, sample={"cpu": 66})
        assert payload is not None
        expected = hist.snapshot(now=now)

        seen_calls: list[tuple[str, str]] = []

        class FakeStore:
            def __init__(self, result: object = None, exc: Exception | None = None) -> None:
                self._result = result
                self._exc = exc

            def get_queue_meta(self, queue_name: str, key: str) -> object:
                seen_calls.append((queue_name, key))
                if self._exc is not None:
                    raise self._exc
                return self._result

        w_ok = SimpleNamespace(store=FakeStore({"thermal": payload}), queue_name="default", name="box1")
        seeded = QueueWorker._load_thermal_history(w_ok)  # type: ignore[arg-type]
        self.assertEqual(seen_calls[-1], ("default", worker_state_key("box1")))
        self.assertEqual(seeded.snapshot(now=now), expected)

        w_missing = SimpleNamespace(store=FakeStore(None), queue_name="default", name="box1")
        self.assertIsNone(QueueWorker._load_thermal_history(w_missing).snapshot(now=now))  # type: ignore[arg-type]

        w_bad = SimpleNamespace(store=FakeStore("corrupt"), queue_name="default", name="box1")
        self.assertIsNone(QueueWorker._load_thermal_history(w_bad).snapshot(now=now))  # type: ignore[arg-type]

        w_err = SimpleNamespace(store=FakeStore(exc=RuntimeError("db offline")), queue_name="default", name="box1")
        self.assertIsNone(QueueWorker._load_thermal_history(w_err).snapshot(now=now))  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
