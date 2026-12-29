# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The fan service (`dasteam.fans.fand`) on a tree of ordinary files that stands for the kernel's
hwmon tree: the curve and its smoothing, hysteresis and slew, each safety rule, the exit rule,
the config, the socket, the probe and `dasteam fans`. No test reads or writes the real hwmon tree, and
time is a counter; the tests of whole processes wait for the service's own messages."""

from __future__ import annotations

import ast
import contextlib
import errno
import io
import json
import math
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.cli import run_cli
from dasteam.fans import cli as fans_cli
from dasteam.fans import fand
from dasteam.fans import install as fans_install
from dasteam.util import ServiceUnavailable, UsageError

BOARD = 5  # the board's own mode of the fake chip
CONFIG = """
profile = "test"
[temperature]
chip = "cputemp"
label = "Tctl"
[limits]
hot_c = 88
hold_max_s = 600
[[channels]]
name = "cpu"
chip = "board"
pwm = 1
fan = 1
floor = 30
[[channels]]
name = "case"
chip = "board"
pwm = 2
fan = 2
floor = 40
[profiles]
test = [[40, 20], [60, 40], [80, 80]]
other = [[40, 50], [80, 60]]
"""
AT_ONCE = CONFIG.replace("hot_c = 88", "hot_c = 88\nhot_after_s = 0")


class Tree(fand.Hwmon):
    """A fake hwmon tree. Records each write as (file name, value); a file name in `fail` refuses
    writes with that errno, and one in `ignore` accepts them without effect."""

    def __init__(self, root: Path) -> None:
        super().__init__(root)
        self.writes: list[tuple[str, int]] = []
        self.fail: dict[str, int] = {}
        self.ignore: set[tuple[str, int]] = set()
        self.chip("hwmon0", "cputemp", temp1_label="Tctl", temp1_input=50000)
        self.chip("hwmon3", "board", fan1_input=900, fan2_input=800,
                  pwm1=128, pwm1_enable=BOARD, pwm2=128, pwm2_enable=BOARD)

    def chip(self, directory: str, name: str, **files: Any) -> Path:
        d = self.root / directory
        d.mkdir(parents=True, exist_ok=True)
        (d / "name").write_text(name + "\n", encoding="utf-8")
        for f, v in files.items():
            (d / f).write_text(f"{v}\n", encoding="utf-8")
        return d

    def set(self, file: str, value: Any, directory: str = "hwmon3") -> None:
        (self.root / directory / file).write_text(f"{value}\n", encoding="utf-8")

    def get(self, file: str, directory: str = "hwmon3") -> int:
        return int((self.root / directory / file).read_text(encoding="utf-8"))

    def write_int(self, path: Path, value: int) -> None:
        self.writes.append((path.name, value))
        if path.name in self.fail:
            raise OSError(self.fail[path.name], os.strerror(self.fail[path.name]), str(path))
        if (path.name, value) not in self.ignore:
            super().write_int(path, value)


class Nct6775Tree(Tree):
    """Reads back like the kernel's nct6775 driver, which derives pwmN_enable from the chip's mode bits
    and the duty: manual mode at duty 255 reads as 0 ("off"), and writing 0 sets the duty to 255."""

    def read_int(self, path: Path) -> int:
        value = super().read_int(path)
        if path.name.endswith("_enable") and value == fand.MODE_MANUAL:
            if super().read_int(path.with_name(path.name.removesuffix("_enable"))) == 255:
                return fand.MODE_FULL
        return value

    def other_program_turns_control_off(self, pwm: int) -> None:
        self.set(f"pwm{pwm}", 255)
        self.set(f"pwm{pwm}_enable", fand.MODE_MANUAL)


class Case(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.state = self.tmp / "state"
        self.state.mkdir()
        self.tree = Tree(self.tmp / "hwmon")
        self.now = 1000.0
        log = mock.patch.object(fand, "log", self.log)
        log.start()
        self.addCleanup(log.stop)
        self.logged: list[str] = []

    def log(self, message: str) -> None:
        self.logged.append(message)

    def service(self, config: str = CONFIG) -> fand.Service:
        s = fand.Service(fand.parse_config(config), self.tree, self.state,
                         clock=lambda: self.now, wall=lambda: 5000.0 + self.now)
        s.start()
        return s

    def temp(self, celsius: float) -> None:
        self.tree.set("temp1_input", round(celsius * 1000), "hwmon0")

    def run_for(self, service: fand.Service, seconds: float) -> None:
        """Control steps for `seconds`, the first one now."""
        end = self.now + seconds
        while self.now < end:
            service.tick()
            self.now += fand.INTERVAL_S

    def duty(self, pwm: int = 1) -> float:
        return fand.duty_from_pwm(self.tree.get(f"pwm{pwm}"))

    def config_file(self, text: str = CONFIG) -> Path:
        path = self.tmp / "fans.toml"
        path.write_text(text, encoding="utf-8")
        path.chmod(0o644)
        return path


class TestCurve(Case):
    def test_piecewise_linear_and_constant_outside_the_points(self) -> None:
        points = ((40.0, 20.0), (60.0, 40.0), (80.0, 80.0))
        for temp, duty in ((-5, 20), (40, 20), (50, 30), (60, 40), (70, 60), (80, 80), (99, 80)):
            self.assertAlmostEqual(fand.curve_duty(points, temp), duty, msg=str(temp))

    def test_a_steady_temperature_reaches_the_curves_duty(self) -> None:
        s = self.service()
        self.temp(70)
        self.run_for(s, 120)
        self.assertAlmostEqual(self.duty(1), 60, delta=0.5)
        self.assertEqual(self.tree.get("pwm1_enable"), fand.MODE_MANUAL)
        self.assertEqual(s.status()["channels"][0]["mode"], "curve")

    def test_a_short_spike_is_averaged_away(self) -> None:
        s = self.service()
        self.temp(60)
        self.run_for(s, 120)
        before = self.duty()
        self.temp(80)  # 2 s of 20 C more: 1.3 C in the mean of 30 s, 2.7 % on this curve
        self.run_for(s, 2)
        self.temp(60)
        self.run_for(s, 30)
        self.assertLess(self.duty() - before, 3.5)

    def test_smoother_is_the_mean_of_its_window(self) -> None:
        sm = fand.Smoother()
        self.assertEqual(sm.add(0, 40), 40)
        self.assertEqual(sm.add(10, 60), 50)
        self.assertEqual(sm.add(30, 60), 60)  # the reading at 0 is 30 s old


class TestHysteresis(Case):
    def test_rises_at_once_and_falls_only_4_degrees_under_for_30_s(self) -> None:
        h = fand.Hysteresis()
        self.assertEqual(h.add(0, 60), 60)
        self.assertEqual(h.add(2, 70), 70)
        self.assertEqual(h.add(4, 66.1), 70)  # not 4 C under
        self.assertEqual(h.add(1000, 66.1), 70)  # however long
        self.assertEqual(h.add(1002, 66), 70)
        self.assertEqual(h.add(1031, 65), 70)  # 29 s
        self.assertEqual(h.add(1032, 65), 65)

    def test_a_return_above_the_band_starts_the_30_s_again(self) -> None:
        h = fand.Hysteresis()
        h.add(0, 70)
        h.add(2, 60)
        h.add(20, 67)
        h.add(22, 60)
        self.assertEqual(h.add(50, 60), 70)
        self.assertEqual(h.add(52, 60), 60)

    def test_the_duty_stays_while_the_temperature_wanders_in_the_band(self) -> None:
        s = self.service()
        self.temp(70)
        self.run_for(s, 120)
        self.tree.writes.clear()
        for temp in (67, 69, 66.5, 70, 68):
            self.temp(temp)
            self.run_for(s, 40)
        self.assertEqual(self.tree.writes, [])


class TestSlew(Case):
    def test_limits_up_and_down(self) -> None:
        self.assertEqual(fand.slew(30, 90, 2), 34)
        self.assertEqual(fand.slew(90, 30, 2), 88)
        self.assertEqual(fand.slew(50, 51, 2), 51)
        self.assertEqual(fand.slew(50, 49.5, 2), 49.5)

    def test_every_step_of_the_service_keeps_the_limits(self) -> None:
        s = self.service()
        one_unit = 100 / 255
        for temp, step in ((80, 4.0), (45, -2.0)):
            self.temp(temp)
            last, moved = self.duty(), 0.0
            for _ in range(100):
                self.run_for(s, 2)
                change = self.duty() - last
                self.assertLessEqual(abs(change), abs(step) + one_unit)
                last, moved = self.duty(), moved + change
            self.assertGreater(moved * step, 0)

    def test_starts_from_the_duty_the_board_left(self) -> None:
        self.tree.set("pwm1", 200)
        s = self.service()
        self.temp(40)
        s.tick()
        self.assertAlmostEqual(self.duty(), 200 / 2.55 - 2, delta=0.5)

    def test_a_long_gap_is_not_time_to_ramp(self) -> None:
        s = self.service()
        s.tick()
        before = self.duty()
        self.temp(80)
        self.now += 3600
        s.tick()
        self.assertLessEqual(self.duty() - before, 2 * fand.INTERVAL_S * fand.SLEW_UP + 0.5)


class TestSafetyRules(Case):
    def settled(self, temp: float = 50, config: str = CONFIG) -> fand.Service:
        s = self.service(config)
        self.temp(temp)
        self.run_for(s, 120)
        return s

    def test_hot_after_0_s_is_full_speed_at_once_and_for_60_s_after(self) -> None:
        s = self.settled(config=AT_ONCE)
        self.temp(88)  # the raw reading; the mean is still near 51 C
        s.tick()
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm2")), (255, 255))
        self.assertLess(s.status()["temperature"]["smoothed"], 60)
        self.assertEqual(s.last_event["kind"], "hot")
        self.temp(50)
        self.now += 2
        self.run_for(s, 58)
        self.assertEqual(self.tree.get("pwm1"), 255)
        self.assertIn("hot", s.alerts)
        self.run_for(s, 4)
        self.assertLess(self.tree.get("pwm1"), 255)
        self.assertNotIn("hot", s.alerts)
        self.assertEqual(s.last_event["kind"], "hot")  # still says what happened last

    def test_just_under_hot_is_not_hot(self) -> None:
        s = self.settled(config=AT_ONCE)
        self.temp(87.9)
        s.tick()
        self.assertLess(self.tree.get("pwm1"), 255)

    def step(self, s: fand.Service, temp: float) -> float:
        """One control step at `temp`, then 2 s; returns the duty it set."""
        self.temp(temp)
        s.tick()
        self.now += 2
        return self.duty()

    def test_a_peak_shorter_than_10_s_is_not_hot(self) -> None:
        s = self.settled()
        last = self.duty()
        for _ in range(3):  # each reading under the limit starts the count again
            for temp in (88, 88, 88, 88, 88, 87):  # under 10 s, and then one reading under the limit
                duty = self.step(s, temp)
                self.assertLessEqual(duty - last, 4 + 100 / 255)  # the curve with its ordinary slew
                last = duty
                self.assertEqual(s.status()["channels"][0]["mode"], "curve")
        self.assertEqual((s.alerts, s.last_event), ({}, None))

    def test_the_10_s_are_the_clocks_and_not_a_number_of_steps(self) -> None:
        s = self.settled()
        self.temp(88)
        for wait, hot in ((9.5, False), (0.25, False), (0.25, True)):
            s.tick()
            self.assertNotIn("hot", s.alerts)
            self.now += wait
        s.tick()
        self.assertIn("hot", s.alerts)

    def test_an_unreadable_temperature_starts_the_count_again(self) -> None:
        s = self.settled()
        for temp in (88, 88, 88, 88, 0, 88, 88, 88):
            self.step(s, temp)
            self.assertNotIn("hot", s.alerts)

    def test_hot_for_10_s_ramps_to_full_speed_at_5_percent_a_second(self) -> None:
        s = self.settled()
        for _ in range(5):
            last = self.step(s, 88)
        self.assertNotIn("hot", s.alerts)
        one_unit = 100 / 255
        steps = 0
        while last < 100:
            duty = self.step(s, 88)
            self.assertEqual(s.status()["channels"][0]["mode"], "full")
            self.assertLessEqual(duty - last, 10 + one_unit)  # never a jump
            if duty < 100:
                self.assertGreaterEqual(duty - last, 10 - one_unit)
            last, steps = duty, steps + 1
        self.assertGreaterEqual(steps, 5)
        self.assertEqual(self.tree.get("pwm2"), 255)
        self.assertEqual((s.last_event["kind"], s.last_event["detail"]), ("hot", "88.0 C, the limit is 88 C"))

    def test_hot_holds_60_s_after_the_last_hot_reading_and_then_falls_by_the_ordinary_slew(self) -> None:
        s = self.settled()
        for _ in range(20):
            self.step(s, 88)
        for _ in range(15):
            self.assertEqual(self.step(s, 50), 100)
        for _ in range(6):  # 30 s into the hold: 10 s of hot readings start the 60 s again
            self.step(s, 88)
        for _ in range(29):  # 2 to 58 s after it
            self.assertEqual(self.step(s, 50), 100)
            self.assertIn("hot", s.alerts)
        last = 100.0
        for _ in range(10):  # from 60 s on
            duty = self.step(s, 50)
            self.assertAlmostEqual(last - duty, 2, delta=0.5)
            last = duty
        self.assertNotIn("hot", s.alerts)

    def test_short_peaks_do_not_extend_the_hold(self) -> None:
        s = self.settled()
        for _ in range(20):
            self.step(s, 88)
        for i in range(1, 30):  # 2 to 58 s after the last hot reading, a peak every 30 s
            self.assertEqual(self.step(s, 88 if i % 15 == 0 else 80), 100)
            self.assertIn("hot", s.alerts)
        for i in range(30, 60):
            self.step(s, 88 if i % 15 == 0 else 80)
            self.assertNotIn("hot", s.alerts)
            self.assertEqual(s.status()["channels"][0]["mode"], "curve")
        self.assertLess(self.duty(), 100)

    def test_a_critical_reading_extends_the_hold(self) -> None:
        s = self.settled()
        for _ in range(20):
            self.step(s, 88)
        for _ in range(15):
            self.step(s, 50)
        self.step(s, 93)
        for _ in range(29):
            self.assertEqual(self.step(s, 50), 100)
        self.assertLess(self.step(s, 50), 100)

    def test_one_critical_reading_is_full_speed_at_once_and_for_60_s(self) -> None:
        s = self.settled()
        self.assertLess(self.step(s, 92.9), 60)
        self.assertEqual(s.alerts, {})
        self.step(s, 50)
        self.assertEqual(self.step(s, 93), 100)
        self.assertEqual(self.tree.get("pwm2"), 255)
        self.assertEqual(s.last_event["detail"], "93.0 C, the critical limit is 93 C")
        for _ in range(29):
            self.assertEqual(self.step(s, 50), 100)
        self.assertAlmostEqual(self.step(s, 50), 98, delta=0.5)
        self.assertEqual(s.alerts, {})

    def test_a_critical_reading_ends_the_ramp(self) -> None:
        s = self.settled()
        for _ in range(6):
            self.step(s, 88)
        self.assertLess(self.duty(), 80)
        self.assertEqual(self.step(s, 93), 100)

    def test_the_limits_of_the_config_are_used(self) -> None:
        s = self.settled(config=CONFIG.replace("hot_c = 88", "hot_c = 80\nhot_after_s = 4\ncritical_over_c = 2"))
        self.step(s, 80)
        self.step(s, 80)
        self.assertEqual(s.alerts, {})
        self.step(s, 80)
        self.assertIn("hot", s.alerts)
        self.assertLess(self.duty(), 80)
        self.assertEqual(self.step(s, 82), 100)

    def test_the_hot_ramp_overrides_a_hold_and_the_firmware_profile(self) -> None:
        for request in ({"cmd": "hold", "channel": "cpu", "duty": 35, "seconds": 500},
                        {"cmd": "profile", "name": "firmware"}):
            with self.subTest(request=request["cmd"]):
                s = self.settled()
                self.assertTrue(s.handle(request)["ok"])
                self.run_for(s, 2)
                if request["cmd"] == "profile":
                    self.tree.set("pwm1", 100)  # the board's own duty
                for _ in range(5):
                    before = self.step(s, 88)
                self.assertAlmostEqual(self.step(s, 88) - before, 10, delta=0.5)
                self.assertEqual(self.tree.get("pwm1_enable"), fand.MODE_MANUAL)

    def test_blind_unreadable(self) -> None:
        s = self.settled()
        (self.tree.root / "hwmon0" / "temp1_input").unlink()
        s.tick()
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm2")), (255, 255))
        self.assertEqual(s.last_event["kind"], "blind")
        self.assertIsNone(s.status()["temperature"]["raw"])

    def test_blind_implausible(self) -> None:
        for value in (0, -40000, 127000, 255000, "garbage", ""):
            with self.subTest(value=value):
                s = self.settled()
                self.tree.set("temp1_input", value, "hwmon0")
                s.tick()
                self.assertEqual(self.tree.get("pwm1"), 255)
                self.assertIn("blind", s.alerts)
                self.temp(50)
                self.now += 2
                s.tick()
                self.assertNotIn("blind", s.alerts)
                self.assertAlmostEqual(self.duty(), 98, delta=0.5)  # and down by the slew limit

    def test_blind_ends_when_the_chip_comes_back_under_another_number(self) -> None:
        s = self.settled()
        (self.tree.root / "hwmon0").rename(self.tree.root / "hwmon7")
        s.tick()
        self.assertIn("blind", s.alerts)
        self.now += 2
        s.tick()
        self.assertNotIn("blind", s.alerts)

    def test_stall_is_full_speed_on_that_channel_after_10_s(self) -> None:
        s = self.settled()
        case = self.tree.get("pwm2")
        self.tree.set("pwm1", 120)
        self.temp(65)  # above the floor
        self.run_for(s, 20)
        self.tree.set("fan1_input", 0)
        self.run_for(s, 10)
        self.assertLess(self.tree.get("pwm1"), 255)
        s.tick()
        self.assertEqual(self.tree.get("pwm1"), 255)
        self.assertLess(self.tree.get("pwm2"), 255)
        self.assertGreaterEqual(self.tree.get("pwm2"), case)
        self.assertEqual((s.last_event["kind"], s.last_event["channel"]), ("stall", "cpu"))

    def test_a_stalled_fan_is_trusted_again_after_60_s_of_turning(self) -> None:
        s = self.settled(70)
        self.tree.set("fan1_input", 0)
        self.run_for(s, 300)
        self.assertEqual(self.tree.get("pwm1"), 255)
        self.tree.set("fan1_input", 1500)
        self.run_for(s, 60)
        self.assertIn("stall:cpu", s.alerts)
        self.run_for(s, 4)
        self.assertNotIn("stall:cpu", s.alerts)
        self.assertLess(self.tree.get("pwm1"), 255)

    def test_no_stall_at_the_floor_or_while_the_tachometer_is_unreadable(self) -> None:
        s = self.settled(35)  # cpu is at its floor of 30 %
        self.tree.set("fan1_input", 0)
        self.run_for(s, 60)
        self.assertEqual(s.alerts, {})
        self.temp(75)
        self.tree.set("fan1_input", "garbage")
        self.run_for(s, 60)
        self.assertNotIn("stall:cpu", s.alerts)

    def test_no_curve_goes_below_a_channels_floor(self) -> None:
        self.settled(35)  # the curve says 20 %
        self.assertEqual(self.tree.get("pwm1"), fand.pwm_from_duty(30))
        self.assertGreaterEqual(self.duty(1), 30)
        self.assertGreaterEqual(self.duty(2), 40)
        self.assertAlmostEqual(self.duty(2), 40, delta=0.5)

    def test_a_board_duty_under_the_floor_is_raised_at_once(self) -> None:
        self.tree.set("pwm1", 10)
        s = self.service()
        self.temp(35)
        s.tick()
        self.assertEqual(self.tree.get("pwm1"), fand.pwm_from_duty(30))

    def test_the_rules_override_a_hold_and_the_firmware_profile(self) -> None:
        for request in ({"cmd": "hold", "channel": "cpu", "duty": 35, "seconds": 500},
                        {"cmd": "profile", "name": "firmware"}):
            with self.subTest(request=request["cmd"]):
                s = self.settled()
                self.assertTrue(s.handle(request)["ok"])
                self.run_for(s, 4)
                self.temp(95)
                s.tick()
                self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (255, fand.MODE_MANUAL))

    def test_a_changed_mode_or_duty_is_taken_back(self) -> None:
        s = self.settled()
        want = self.tree.get("pwm1")
        self.tree.set("pwm1_enable", BOARD)
        self.tree.set("pwm1", 99)
        s.tick()
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (want, fand.MODE_MANUAL))


    def test_another_writer_is_an_alert_until_it_is_gone_for_60_s(self) -> None:
        s = self.settled()
        want = self.tree.get("pwm1")
        for _ in range(5):
            self.tree.set("pwm1", 99)
            self.run_for(s, 2)
            self.assertEqual(self.tree.get("pwm1"), want)
        self.assertEqual([(a["kind"], a["channel"]) for a in s.status()["alerts"]], [("writer", "cpu")])
        self.assertEqual(len([m for m in self.logged if m.startswith("writer:cpu: another")]), 1)
        self.run_for(s, 64)
        self.assertEqual(s.alerts, {})

    def test_the_writer_alert_carries_the_values_it_compared(self) -> None:
        s = self.settled()
        want = self.tree.get("pwm1")
        self.tree.set("pwm1_enable", BOARD)  # the mode changed
        s.tick()
        self.assertEqual(s.alerts["writer:cpu"],
                         f"another program changes this fan (mode={BOARD} pwm_read={want} accepted={want})")
        self.assertEqual([m for m in self.logged if m.startswith("writer:cpu")], [f"writer:cpu: {s.alerts['writer:cpu']}"])
        self.run_for(s, 64)
        self.assertEqual(s.alerts, {})
        want = self.tree.get("pwm1")
        self.tree.set("pwm1", 99)  # the duty differs from what was accepted
        s.tick()
        self.assertEqual(s.alerts["writer:cpu"],
                         f"another program changes this fan (mode={fand.MODE_MANUAL} pwm_read=99 accepted={want})")

    def test_full_speed_on_nct6775_is_not_another_writer(self) -> None:
        self.tree = Nct6775Tree(self.tmp / "hwmon")
        for temp in (93, 88):  # at once, and by the ramp
            with self.subTest(temp=temp):
                s = self.settled()
                self.temp(temp)
                self.run_for(s, 60)
                self.assertEqual(self.tree.read_int(self.tree.root / "hwmon3" / "pwm1_enable"), fand.MODE_FULL)
                self.assertEqual(list(s.alerts), ["hot"])
                self.temp(50)
                self.run_for(s, 120)  # held, and down again
                self.assertLess(self.duty(), 60)
                self.assertEqual(s.alerts, {})
        self.assertEqual([m for m in self.logged if m.startswith("writer")], [])

    def test_control_turned_off_by_another_program_is_another_writer(self) -> None:
        self.tree = Nct6775Tree(self.tmp / "hwmon")
        s = self.settled()
        want = self.tree.get("pwm1")
        self.tree.other_program_turns_control_off(1)
        s.tick()
        self.assertEqual(s.alerts["writer:cpu"],
                         f"another program changes this fan (mode=0 pwm_read=255 accepted={want})")
        self.assertEqual(self.tree.get("pwm1"), want)

    def test_a_driver_that_rounds_is_not_another_writer(self) -> None:
        write = self.tree.write_int
        with mock.patch.object(self.tree, "write_int", lambda p, v: write(p, v if p.name.endswith("enable") else v // 8 * 8)):
            s = self.settled(70)
            self.tree.writes.clear()
            self.run_for(s, 60)
        self.assertEqual((s.alerts, self.tree.writes), ({}, []))

    def test_manual_mode_by_something_unknown_is_logged_at_the_first_start_only(self) -> None:
        self.tree.set("pwm1_enable", 1)
        for expected in (1, 0):
            self.logged.clear()
            self.service().tick()
            self.assertEqual(len([m for m in self.logged if m.startswith("cpu: already in manual mode")]), expected)


class Listings:
    """Counts the directory listings and the file reads of a stretch of control steps."""

    def __init__(self) -> None:
        self.listed: list[str] = []
        self.read: list[str] = []

    @contextlib.contextmanager
    def counting(self) -> Any:
        iterdir, read_text = Path.iterdir, Path.read_text

        def counted_iterdir(path: Path) -> Any:
            self.listed.append(path.name)
            return iterdir(path)

        def counted_read_text(path: Path, *args: Any, **kwargs: Any) -> str:
            self.read.append(path.name)
            return read_text(path, *args, **kwargs)

        with mock.patch.object(Path, "iterdir", counted_iterdir), mock.patch.object(Path, "read_text", counted_read_text):
            yield self


class TestSteadyStep(Case):
    """A steady control step reads the files it needs and lists no directory, also when the config
    selects the temperature by label (one lookup, until a read fails)."""

    def test_a_steady_step_reads_one_temperature_file_and_lists_nothing(self) -> None:
        s = self.service()
        s.tick()
        self.now += 2
        with Listings().counting() as seen:
            for _ in range(5):
                s.tick()
                self.now += 2
        self.assertEqual(seen.listed, [])
        self.assertEqual([n for n in seen.read if n.startswith("temp")], ["temp1_input"] * 5)  # one a step, no label
        self.assertEqual(s.raw, 50.0)

    def test_after_a_failed_read_the_next_step_looks_the_label_up_again(self) -> None:
        s = self.service()
        s.tick()
        (self.tree.root / "hwmon0" / "temp1_input").unlink()
        self.now += 2
        s.tick()
        self.assertIsNone(s.raw)
        self.assertIn("blind", s.alerts)
        self.tree.set("temp1_input", 61000, "hwmon0")
        self.now += 2
        with Listings().counting() as seen:
            s.tick()
        self.assertEqual(s.raw, 61.0)
        self.assertIsNone(s.alerts.get("blind"))
        self.assertIn("hwmon0", seen.listed)
        self.assertIn("temp1_label", seen.read)

    def test_a_chip_directory_that_is_replaced_is_found_again(self) -> None:
        s = self.service()
        s.tick()
        shutil.rmtree(self.tree.root / "hwmon0")  # the driver is loaded anew, its sensors numbered differently
        self.tree.chip("hwmon5", "cputemp", temp1_label="Tdie", temp1_input=40000, temp2_label="Tctl", temp2_input=70000)
        self.now += 2
        s.tick()
        self.assertIsNone(s.raw)
        self.now += 2
        s.tick()
        self.assertEqual(s.raw, 70.0)
        self.assertIsNone(s.alerts.get("blind"))
        self.now += 2
        with Listings().counting() as seen:
            s.tick()
        self.assertEqual((s.raw, seen.listed), (70.0, []))

    def test_a_failing_channel_does_not_make_the_temperature_look_up_its_label_again(self) -> None:
        s = self.service()
        s.tick()
        (self.tree.root / "hwmon3" / "fan1_input").unlink()  # each step forgets the chip of the channel
        self.now += 2
        with Listings().counting() as seen:
            for _ in range(3):
                s.tick()
                self.now += 2
        self.assertEqual(s.raw, 50.0)
        self.assertNotIn("hwmon0", seen.listed)
        self.assertNotIn("temp1_label", seen.read)

    def test_a_temperature_chosen_by_number_lists_nothing_either(self) -> None:
        s = self.service(CONFIG.replace('label = "Tctl"', "input = 1"))
        s.tick()
        self.now += 2
        with Listings().counting() as seen:
            s.tick()
        self.assertEqual((seen.listed, s.raw), ([], 50.0))


class TestFailedWrites(Case):
    def test_one_channel_that_refuses_writes_does_not_stop_the_other(self) -> None:
        for error in (errno.EIO, errno.EACCES):
            with self.subTest(errno.errorcode[error]):
                self.tree.set("pwm1", 128)
                s = self.service()
                self.temp(70)
                self.tree.fail = {"pwm1": error}
                self.run_for(s, 120)
                self.assertAlmostEqual(self.duty(2), 60, delta=0.5)
                self.assertEqual(s.last_event["kind"], "write")
                self.assertEqual(s.last_event["channel"], "cpu")
                alerts = s.status()["alerts"]
                self.assertEqual([(a["kind"], a["channel"]) for a in alerts], [("write", "cpu")])
                self.assertEqual(len([m for m in self.logged if m.startswith("write:cpu: the duty")]), 1)
                self.tree.fail = {}
                self.run_for(s, 120)
                self.assertEqual(s.alerts, {})
                self.assertAlmostEqual(self.duty(1), 60, delta=0.5)
                self.logged.clear()

    def test_a_duty_file_that_became_read_only(self) -> None:
        if os.geteuid() == 0:
            self.skipTest("root writes to read-only files")
        s = self.service()
        s.tick()
        (self.tree.root / "hwmon3" / "pwm1").chmod(0o444)
        self.temp(95)
        self.now += 2
        s.tick()
        self.assertIn("write:cpu", s.alerts)
        self.assertEqual(self.tree.get("pwm2"), 255)


class TestExitRule(Case):
    def test_full_speed_in_manual_mode_first_and_then_the_boards_mode(self) -> None:
        s = self.service()
        self.run_for(s, 60)
        self.tree.writes.clear()
        self.assertEqual(s.release(), [])
        self.assertEqual(self.tree.writes, [
            ("pwm1_enable", 1), ("pwm1", 255), ("pwm2_enable", 1), ("pwm2", 255),
            ("pwm1_enable", BOARD), ("pwm2_enable", BOARD)])
        self.tree.writes.clear()
        self.assertEqual(s.release(), [])  # again: the board has them
        self.assertEqual(self.tree.writes, [])

    def test_a_board_that_does_not_take_its_mode_keeps_full_speed(self) -> None:
        s = self.service()
        s.tick()
        self.tree.ignore = {("pwm1_enable", BOARD)}
        errors = s.release()
        self.assertEqual(len(errors), 1)
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (255, 1))
        self.assertEqual(self.tree.get("pwm2_enable"), BOARD)

    def test_a_channel_that_fails_does_not_keep_the_others(self) -> None:
        s = self.service()
        s.tick()
        self.tree.fail = {"pwm1": errno.EIO, "pwm1_enable": errno.EIO}
        self.assertTrue(s.release())
        self.assertEqual((self.tree.get("pwm2"), self.tree.get("pwm2_enable")), (255, BOARD))

    def test_an_output_found_in_manual_mode_stays_at_full_speed(self) -> None:
        self.tree.set("pwm1_enable", 1)
        self.tree.set("pwm1", 90)
        s = self.service()
        s.tick()
        self.assertEqual(s.release(), [])
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (255, 1))

    def test_the_boards_mode_survives_a_run_that_could_not_restore_it(self) -> None:
        self.service().tick()  # killed: nothing is restored
        self.assertEqual(self.tree.get("pwm1_enable"), 1)
        s = self.service()
        self.assertEqual([ch.firmware_mode for ch in s.channels], [BOARD, BOARD])

    def test_the_configs_mode_is_used_when_the_board_was_found_in_manual(self) -> None:
        self.tree.set("pwm1_enable", 1)
        s = self.service(CONFIG.replace("floor = 30", "floor = 30\nfirmware_mode = 5"))
        s.tick()
        self.assertEqual(s.release(), [])
        self.assertEqual(self.tree.get("pwm1_enable"), BOARD)

    def test_modes_are_saved_before_the_first_write(self) -> None:
        self.service()
        self.assertEqual(self.tree.writes, [])
        self.assertEqual([(r.pwm, m) for r, m in fand.load_modes(self.state)], [(1, BOARD), (2, BOARD)])

    def release(self, text: str = CONFIG) -> int:
        return fand.run_release(self.config_file(text), self.tree, self.state, force=False)

    def test_release_uses_the_saved_modes_even_with_a_broken_config(self) -> None:
        self.service().tick()
        self.assertEqual(self.release("not toml ["), 0)
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (255, BOARD))

    def test_release_without_saved_modes_uses_the_config(self) -> None:
        self.tree.set("pwm1_enable", 1)
        self.assertEqual(self.release(), 0)
        self.assertEqual((self.tree.get("pwm1"), self.tree.get("pwm1_enable")), (255, 1))

    def test_release_refuses_while_the_service_runs_unless_forced(self) -> None:
        lock = fand.acquire_lock(self.state)
        try:
            self.service().tick()
            self.assertEqual(self.release(), 1)
            self.assertEqual(self.tree.get("pwm1_enable"), 1)
            self.assertEqual(fand.run_release(self.config_file(), self.tree, self.state, force=True), 0)
            self.assertEqual(self.tree.get("pwm1_enable"), BOARD)
        finally:
            os.close(lock)

    def test_a_refused_config_leaves_no_low_manual_duty(self) -> None:
        self.tree.set("pwm1_enable", 1)
        self.tree.set("pwm1", 60)
        status = fand.run_service(self.config_file("profile = 3"), self.tree, self.state)
        self.assertEqual(status, fand.EX_CONFIG)
        self.assertEqual(self.tree.get("pwm1"), 255)
        self.assertEqual((self.tree.get("pwm2"), self.tree.get("pwm2_enable")), (128, BOARD))  # the board's

    def test_a_missing_chip_ends_the_start_with_the_exit_rule(self) -> None:
        self.tree.set("pwm1_enable", 1)
        self.tree.set("pwm1", 60)
        text = CONFIG.replace('chip = "cputemp"', 'chip = "gone"')
        self.assertEqual(fand.run_service(self.config_file(text), self.tree, self.state), 1)
        self.assertEqual(self.tree.get("pwm1"), 255)


class TestMonitorOnly(Case):
    def setUp(self) -> None:
        super().setUp()
        for name in ("pwm1", "pwm2"):
            (self.tree.root / "hwmon3" / name).chmod(0o444)

    def test_reports_and_never_writes(self) -> None:
        s = self.service()
        self.temp(95)
        self.run_for(s, 60)
        st = s.status()
        self.assertEqual((st["mode"], st["profile"]), ("monitor", None))
        self.assertEqual([(c["rpm"], c["pwm"], c["mode"]) for c in st["channels"]],
                         [(900, 128, "monitor"), (800, 128, "monitor")])
        self.assertEqual(st["alerts"][0]["kind"], "hot")
        self.assertEqual(s.release(), [])
        self.assertEqual(self.tree.writes, [])

    def test_refuses_control_requests(self) -> None:
        s = self.service()
        for request in ({"cmd": "profile", "name": "other"}, {"cmd": "curve", "profile": "test", "points": [[1, 2]]},
                        {"cmd": "hold", "channel": "cpu", "duty": 50, "seconds": 5}):
            self.assertIn("monitored only", s.handle(request)["error"])

    def test_a_channel_with_a_tachometer_only(self) -> None:
        s = self.service(CONFIG + "")
        self.assertFalse(s.controls)
        cfg = fand.parse_config('[temperature]\nchip = "cputemp"\ninput = 1\n'
                                '[[channels]]\nname = "aux"\nchip = "board"\nfan = 2\n')
        s = fand.Service(cfg, self.tree, self.state, clock=lambda: self.now)
        s.start()
        s.tick()
        self.assertEqual(s.status()["channels"][0]["rpm"], 800)


class TestRequests(Case):
    def test_profile(self) -> None:
        s = self.service()
        self.temp(40)
        self.run_for(s, 120)
        self.assertEqual(s.handle({"cmd": "profile", "name": "other"}), {"ok": True, "profile": "other"})
        self.run_for(s, 60)
        self.assertAlmostEqual(self.duty(), 50, delta=0.5)
        self.assertFalse(s.handle({"cmd": "profile", "name": "none"})["ok"])
        self.assertFalse(s.handle({"cmd": "profile", "name": ["test"]})["ok"])

    def test_a_quieter_profile_is_not_held_by_the_old_ones_peak(self) -> None:
        s = self.service()
        self.temp(70)
        self.run_for(s, 120)
        self.temp(67)  # inside the hysteresis band
        self.run_for(s, 60)
        s.handle({"cmd": "profile", "name": "other"})
        self.run_for(s, 60)
        self.assertAlmostEqual(self.duty(), 50 + 27 / 4, delta=0.5)

    def test_firmware_hands_the_fans_back_and_takes_them_again(self) -> None:
        s = self.service()
        self.run_for(s, 10)
        self.tree.writes.clear()
        self.assertTrue(s.handle({"cmd": "profile", "name": "firmware"})["ok"])
        self.run_for(s, 20)
        self.assertEqual(self.tree.writes[:3], [("pwm1_enable", 1), ("pwm1", 255), ("pwm1_enable", BOARD)])
        self.assertEqual(len(self.tree.writes), 6)  # once for each channel, then left alone
        self.assertEqual(s.status()["channels"][0]["mode"], "firmware")
        s.handle({"cmd": "profile", "name": "test"})
        s.tick()
        self.assertEqual(self.tree.get("pwm1_enable"), 1)

    def test_firmware_is_refused_when_the_boards_mode_is_not_known(self) -> None:
        self.tree.set("pwm2_enable", 1)
        s = self.service()
        answer = s.handle({"cmd": "profile", "name": "firmware"})
        self.assertIn("the board's mode of case is not known", answer["error"])
        self.assertEqual(s.profile, "test")

    def test_curve_is_clamped_to_the_limits(self) -> None:
        s = self.service()
        answer = s.handle({"cmd": "curve", "profile": "test",
                           "points": [[-10, -5], [50, 10], [85, 90], [100, 95], [120, 300]]})
        self.assertEqual(answer["points"], [[0, 30], [50, 30], [85, 90], [88, 100]])
        self.temp(40)
        self.run_for(s, 120)
        self.assertGreaterEqual(self.duty(1), 30)
        self.assertGreaterEqual(self.duty(2), 40)

    def test_bad_curves_are_refused_and_change_nothing(self) -> None:
        s = self.service()
        before = s.profiles["test"]
        for points in ([], "x", None, [[1]], [[1, 2, 3]], [[50, 40], [40, 50]], [[40, 50], [50, 40]], [[40, 40], [40, 50]],
                       [[math.nan, 50]], [[50, math.nan]], [[50, math.inf]], [[True, 50]], [["50", 50]], [[10 ** 400, 50]],
                       [[i, 50] for i in range(17)]):
            with self.subTest(points=str(points)[:40]):
                self.assertFalse(s.handle({"cmd": "curve", "profile": "test", "points": points})["ok"])
        self.assertFalse(s.handle({"cmd": "curve", "profile": "new", "points": [[40, 50]]})["ok"])
        self.assertFalse(s.handle({"cmd": "curve", "profile": "firmware", "points": [[40, 50]]})["ok"])
        self.assertEqual(s.profiles["test"], before)

    def test_hold_is_clamped_and_ends(self) -> None:
        s = self.service()
        self.temp(35)
        self.run_for(s, 120)
        answer = s.handle({"cmd": "hold", "channel": "cpu", "duty": 5, "seconds": 1e9})
        self.assertEqual((answer["duty"], answer["seconds"]), (30, 600))
        answer = s.handle({"cmd": "hold", "channel": "cpu", "duty": 70, "seconds": 100})
        self.run_for(s, 98)
        self.assertAlmostEqual(self.duty(1), 70, delta=0.5)
        self.assertAlmostEqual(self.duty(2), 40, delta=0.5)
        self.assertEqual(s.status()["channels"][0]["mode"], "hold")
        self.run_for(s, 100)
        self.assertAlmostEqual(self.duty(1), 30, delta=0.5)
        self.assertEqual(s.status()["channels"][0]["mode"], "curve")

    def test_hold_of_zero_seconds_ends_one(self) -> None:
        s = self.service()
        s.handle({"cmd": "hold", "channel": "cpu", "duty": 70, "seconds": 100})
        s.handle({"cmd": "hold", "channel": "cpu", "duty": 70, "seconds": 0})
        self.assertIsNone(s.channels[0].hold)

    def test_bad_requests(self) -> None:
        s = self.service()
        for request in ([], "status", None, {}, {"cmd": []}, {"cmd": "nothing"}, {"cmd": "status", "x": 1}, {"cmd": "profile"},
                        {"cmd": "limits", "hot_c": 120}, {"cmd": "hold", "channel": "none", "duty": 50, "seconds": 5},
                        {"cmd": "hold", "channel": "cpu", "duty": math.nan, "seconds": 5},
                        {"cmd": "hold", "channel": "cpu", "duty": 50, "seconds": math.inf},
                        {"cmd": "hold", "channel": "cpu", "duty": 50, "seconds": -1}):
            with self.subTest(request=request):
                answer = s.handle(request)
                self.assertFalse(answer["ok"])
                self.assertTrue(answer["error"])


class TestConfig(Case):
    def refuse(self, text: str, message: str) -> None:
        with self.assertRaisesRegex(fand.ConfigError, message):
            fand.parse_config(text)

    def test_defaults(self) -> None:
        cfg = fand.parse_config('[temperature]\nchip = "c"\ninput = 1\n[[channels]]\nname = "a"\nchip = "b"\npwm = 1\nfloor = 30\n')
        self.assertEqual((cfg.hot_c, cfg.profile, cfg.socket_path), (88, "quiet", fand.DEFAULT_SOCKET))
        self.assertEqual((cfg.hot_after_s, cfg.critical_over_c), (10, 5))
        self.assertEqual(set(cfg.profiles), {"quiet", "balanced", "cool"})

    def test_the_default_profiles_are_curves_that_end_at_full_speed_before_hot(self) -> None:
        for name, points in fand.DEFAULT_PROFILES.items():
            self.assertEqual(fand.parse_points(points), points, name)
            self.assertEqual(points[-1][1], 100, name)
            self.assertLess(points[-1][0], fand.DEFAULT_HOT_C, name)

    def test_errors_say_what_is_wrong(self) -> None:
        for old, new, message in (
            ("hot_c = 88", "hot_c = 200", "hot_c must be a number from 50 to 105"),
            ("hot_c = 88", "hot_c = nan", "hot_c must be a number"),
            ("hot_c = 88", "hot = 88", r"\[limits\]: unknown key hot"),
            ("hot_c = 88", "hot_after_s = -1", r"\[limits\]: hot_after_s must be a number from 0 to 60"),
            ("hot_c = 88", "hot_after_s = 60.5", r"\[limits\]: hot_after_s must be a number from 0 to 60"),
            ("hot_c = 88", "hot_after_s = true", r"\[limits\]: hot_after_s must be a number"),
            ("hot_c = 88", "critical_over_c = 0.5", r"\[limits\]: critical_over_c must be a number from 1 to 15"),
            ("hot_c = 88", "critical_over_c = 16", r"\[limits\]: critical_over_c must be a number from 1 to 15"),
            ("floor = 30", "", "channel cpu: a channel with a pwm needs a floor"),
            ("floor = 30", "floor = 130", "channel cpu: floor must be a number from 0 to 100"),
            ("floor = 30", "floor = true", "channel cpu: floor must be a number"),
            ("floor = 30", "floor = 30\nfirmware_mode = 1", "firmware_mode must be"),
            ("pwm = 1", "pwm = 0", "channel cpu: pwm must be the number"),
            ("pwm = 1", "pwm = 2", "its name or its pwm is used twice"),
            ('name = "case"', 'name = "cpu"', "its name or its pwm is used twice"),
            ('label = "Tctl"', "", "either label or input"),
            ('chip = "cputemp"', "", r"\[temperature\]: chip"),
            ('profile = "test"', 'profile = "loud"', "profile 'loud' is not one of"),
            ("[60, 40]", "[30, 40]", "profile test: the temperatures of a curve must rise"),
            ("[60, 40]", "[60, 10]", "profile test: the duties"),
            ("[80, 80]", "[80, 101]", "profile test: duties are percent"),
            ("other =", "firmware =", "profile firmware is the board's own control"),
        ):
            with self.subTest(new=new, message=message):
                self.assertIn(old, CONFIG)
                self.refuse(CONFIG.replace(old, new, 1), message)
        self.refuse("x = [", "not valid TOML")
        for text in ("profiles = 3\n" + CONFIG.partition("[profiles]")[0], "limits = 3\n" + CONFIG.replace("[limits]", "[socket]")):
            self.refuse(text, "is not a table|unknown key")
        self.refuse('[temperature]\nchip = "c"\ninput = 1\n', "name at least one fan")

    def test_a_file_that_others_can_write_is_refused(self) -> None:
        path = self.config_file()
        fand.load_config(path)
        path.chmod(0o664)
        with self.assertRaisesRegex(fand.ConfigError, "writable by it alone"):
            fand.load_config(path)
        path.chmod(0o644)
        with mock.patch.object(os, "geteuid", return_value=os.geteuid() + 1), \
                self.assertRaisesRegex(fand.ConfigError, "must belong to"):
            fand.load_config(path)

    def test_missing_file_and_unknown_group(self) -> None:
        with self.assertRaisesRegex(fand.ConfigError, "No such file"):
            fand.load_config(self.tmp / "none.toml")
        with self.assertRaisesRegex(fand.ConfigError, "no group"):
            fand.load_config(self.config_file(CONFIG + '[socket]\ngroup = "no-such-group"\n'))

    def test_two_chips_of_one_name_need_the_device(self) -> None:
        d = self.tree.chip("hwmon4", "board", pwm1=1, pwm1_enable=BOARD, pwm2=1, pwm2_enable=BOARD)
        for directory, dev in ((self.tree.root / "hwmon3", "chip.656"), (d, "chip.700")):
            (self.tmp / dev).mkdir()
            (directory / "device").symlink_to(self.tmp / dev)
        with self.assertRaisesRegex(fand.HardwareError, "add device = one of 'chip.656', 'chip.700'"):
            self.service()
        s = self.service(CONFIG.replace('chip = "board"', 'chip = "board"\ndevice = "chip.656"'))
        s.tick()
        self.assertEqual(self.tree.get("pwm1", "hwmon4"), 1)


class TestSocket(Case):
    """A service and its loop in a thread; the clock is real here, and nothing waits for it."""

    def setUp(self) -> None:
        super().setUp()
        self.path = self.tmp / "fand.sock"
        cfg = fand.parse_config(CONFIG)
        service = fand.Service(cfg, self.tree, self.state)
        service.start()
        listener = fand.bind_socket(self.path, None)
        self.addCleanup(listener.close)
        self.loop = fand.Loop(service, listener)
        thread = threading.Thread(target=self.loop.run)
        thread.start()
        self.addCleanup(thread.join)
        self.addCleanup(self.loop.stop)

    def connect(self) -> socket.socket:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.addCleanup(s.close)
        s.settimeout(10)
        s.connect(str(self.path))
        return s

    def cli(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(out):
            status = run_cli(["fans", "--socket", str(self.path), *argv])
        return status, out.getvalue()

    def test_round_trip_of_every_command(self) -> None:
        self.assertEqual(self.cli("profile", "other"), (0, "profile other\n"))
        self.assertEqual(self.cli("curve", "other", "45:10", "90:120"), (0, "curve other: 45:30 88:100\n"))
        self.assertEqual(self.cli("hold", "cpu", "10", "2h"), (0, "cpu: 30 % for 600 s\n"))
        status, text = self.cli("status")
        self.assertEqual(status, 0)
        self.assertIn("profile other  cputemp/Tctl 50 C", text)
        self.assertIn(", full speed after 10 s at 88 C, at once at 93 C)", text)
        self.assertRegex(text, r"cpu +\S+ % +900 rpm  (curve, )?hold \d+s left  floor 30 %")
        self.assertEqual(self.cli("hold", "cpu", "10", "0"), (0, "cpu: back to the curve\n"))
        status, text = self.cli("profile", "none")
        self.assertEqual((status, text), (64, "dasteam: no such profile; there are quiet, balanced, cool, test, other, firmware\n"))

    def test_json_status(self) -> None:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(run_cli(["--json", "fans", "--socket", str(self.path), "status"]), 0)
        answer = json.loads(out.getvalue())
        self.assertEqual(answer["mode"], "control")
        self.assertEqual(answer["limits"], {"hot_c": 88, "hot_after_s": 10, "critical_over_c": 5, "hold_max_s": 600})

    def test_several_requests_in_pieces_on_one_connection(self) -> None:
        s = self.connect()
        s.sendall(b'{"cmd": "sta')
        s.sendall(b'tus"}\n\nnot json\n{"cmd": "profile", "name": "other"}\n')
        with s.makefile("rb") as f:
            answers = [json.loads(f.readline()) for _ in range(3)]
        self.assertEqual([a["ok"] for a in answers], [True, False, True])
        self.assertEqual(answers[1]["error"], "not a line of JSON")

    def test_an_endless_line_ends_the_connection_and_not_the_service(self) -> None:
        s = self.connect()
        with contextlib.suppress(OSError):
            s.sendall(b"x" * (fand.MAX_LINE + 5000))
        with contextlib.suppress(OSError):
            while s.recv(4096):
                pass
        self.assertEqual(self.cli("status")[0], 0)

    def test_more_clients_than_allowed(self) -> None:
        held = [self.connect() for _ in range(fand.MAX_CLIENTS)]
        for s in held:
            s.sendall(b'{"cmd": "status"}\n')
            self.assertTrue(s.recv(1))
        extra = self.connect()
        self.assertEqual(extra.recv(1), b"")

    def test_socket_mode_and_group(self) -> None:
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        other = self.tmp / "g.sock"
        group = fand.grp.getgrgid(os.getgid()).gr_name
        fand.bind_socket(other, group).close()
        self.assertEqual(other.stat().st_mode & 0o777, 0o660)
        fand.bind_socket(other, group).close()  # a socket left by a killed run is replaced
        (self.tmp / "file").write_text("x", encoding="utf-8")
        with self.assertRaisesRegex(OSError, "not a socket"):
            fand.bind_socket(self.tmp / "file", None)


class TestProcess(Case):
    """The file as systemd runs it: `python3 -I <file>`, on the fake tree."""

    def setUp(self) -> None:
        super().setUp()
        self.path = self.tmp / "fand.sock"
        self.notify = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self.addCleanup(self.notify.close)
        self.notify.bind(str(self.tmp / "notify"))
        self.notify.settimeout(60)

    def args(self, *command: str, config: str | None = None) -> list[str]:
        path = self.config_file(config or CONFIG + f'[socket]\npath = "{self.path}"\n')
        return [sys.executable, "-I", fand.__file__, "--config", str(path), "--hwmon-root", str(self.tree.root),
                "--state-dir", str(self.state), *command]

    def start(self) -> subprocess.Popen[bytes]:
        p = subprocess.Popen(self.args("run"), stderr=subprocess.DEVNULL,
                             env={**os.environ, "NOTIFY_SOCKET": str(self.tmp / "notify")})
        self.addCleanup(p.wait)
        self.addCleanup(p.kill)
        self.assertEqual(self.notify.recv(200), b"READY=1\nWATCHDOG=1")  # after its first step
        self.assertEqual(self.tree.get("pwm1_enable"), 1)
        return p

    def outputs(self) -> list[int]:
        return [self.tree.get(f) for f in ("pwm1", "pwm1_enable", "pwm2", "pwm2_enable")]

    def release(self) -> int:
        return subprocess.run(self.args("release"), stderr=subprocess.DEVNULL, check=False, timeout=60).returncode

    def test_stop_applies_the_exit_rule(self) -> None:
        for sig in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(sig.name):
                p = self.start()
                p.send_signal(sig)
                self.assertEqual(self.notify.recv(200), b"STOPPING=1")
                self.assertEqual(p.wait(60), 0)
                self.assertEqual(self.outputs(), [255, BOARD, 255, BOARD])
                self.assertFalse(self.path.exists())

    def test_a_killed_loop_is_released_from_outside(self) -> None:
        for sig in (signal.SIGKILL, signal.SIGABRT):  # SIGABRT: systemd's watchdog
            with self.subTest(sig.name):
                p = self.start()
                p.send_signal(sig)
                p.wait(60)
                self.assertEqual(self.tree.get("pwm1_enable"), 1)  # it could do nothing itself
                self.assertEqual(self.release(), 0)
                self.assertEqual(self.outputs(), [255, BOARD, 255, BOARD])

    def test_a_second_service_is_refused_and_disturbs_nothing(self) -> None:
        self.start()
        before = self.outputs()
        second = subprocess.run(self.args("run"), stderr=subprocess.PIPE, text=True, check=False, timeout=60)
        self.assertEqual(second.returncode, 1)
        self.assertIn("is running here", second.stderr)
        self.assertEqual(self.outputs()[1::2], before[1::2])
        self.assertEqual(self.release(), 1)
        self.assertEqual(self.outputs()[1::2], [1, 1])

    def test_a_bad_config_is_one_clear_line(self) -> None:
        self.tree.set("pwm1_enable", 1)
        self.tree.set("pwm1", 60)
        p = subprocess.run(self.args("run", config=CONFIG.replace("floor = 30", "flor = 30")),
                           stderr=subprocess.PIPE, text=True, check=False, timeout=60)
        self.assertEqual(p.returncode, fand.EX_CONFIG)
        self.assertRegex(p.stderr, r"^dasteam-fand: not started: \S+fans\.toml: \[\[channels\]\] number 1: unknown key flor\n$")
        self.assertEqual(self.tree.get("pwm1"), 255)

    def test_a_step_that_raises_still_applies_the_exit_rule(self) -> None:
        # In-process: `run_service` with a control step that has a bug.
        def run(loop: fand.Loop) -> None:
            loop.service.tick()
            self.assertEqual(self.tree.get("pwm1_enable"), 1)
            raise ZeroDivisionError

        with mock.patch.object(fand.Loop, "run", run), \
                mock.patch.object(fand.signal, "signal"), self.assertRaises(ZeroDivisionError):
            fand.run_service(self.config_file(CONFIG + f'[socket]\npath = "{self.path}"\n'), self.tree, self.state)
        self.assertEqual(self.outputs(), [255, BOARD, 255, BOARD])


class TestProbe(Case):
    """The fans of the fake board: fan2 belongs to pwm1 and fan1 to pwm2; pwm3 has no fan."""

    FAN_OF = {1: 2, 2: 1}

    def setUp(self) -> None:
        super().setUp()
        self.tree.set("name", "k10temp", "hwmon0")  # a name the probe knows as a CPU's
        self.tree.set("pwm3", 100)
        self.tree.set("pwm3_enable", BOARD)
        self.pulses: list[tuple[int, float]] = []

    def pulse(self, ref: fand.PwmRef, duty: float) -> None:
        self.pulses.append((ref.pwm, duty))
        self.tree.set(f"pwm{ref.pwm}", fand.pwm_from_duty(duty))
        self.tree.set(f"pwm{ref.pwm}_enable", 1)
        if ref.pwm in self.FAN_OF:
            self.tree.set(f"fan{self.FAN_OF[ref.pwm]}_input", int(15 * duty))

    def test_maps_each_pwm_one_at_a_time_and_puts_it_back(self) -> None:
        self.tree.set("pwm2_enable", 1)
        self.tree.set("pwm2", 200)
        found = fand.Prober(self.tree, self.pulse).run()
        self.assertEqual({r.pwm: fan for r, fan in found.items()}, {1: 2, 2: 1, 3: None})
        self.assertEqual(self.pulses, [(p, d) for p in (1, 2, 3) for d in (fand.PROBE_LOW, 100.0)])
        self.assertEqual([self.tree.get(f"pwm{n}_enable") for n in (1, 2, 3)], [BOARD, 1, BOARD])
        self.assertEqual(self.tree.get("pwm2"), 200)

    def test_puts_the_output_back_when_a_pulse_fails(self) -> None:
        def fail(ref: fand.PwmRef, duty: float) -> None:
            self.pulse(ref, duty)
            raise fand.ProbeError("too hot")
        with self.assertRaises(fand.ProbeError):
            fand.Prober(self.tree, fail).run()
        self.assertEqual(self.tree.get("pwm1_enable"), BOARD)
        self.assertEqual({p for p, _ in self.pulses}, {1})

    def test_the_real_pulse_stops_when_the_cpu_gets_hot_or_on_a_signal(self) -> None:
        for what in ("hot", "signal"):
            with self.subTest(what):
                self.temp(50)
                prober = fand.Prober(self.tree, sleep=lambda s: self.temp(85) if what == "hot" else prober.cancel())
                with self.assertRaisesRegex(fand.ProbeError, "85 C" if what == "hot" else "interrupted"):
                    prober.run()
                self.assertEqual(self.tree.get("pwm1_enable"), BOARD)

    def test_does_not_start_on_a_warm_or_unreadable_cpu(self) -> None:
        for value in (70000, 0):
            self.tree.set("temp1_input", value, "hwmon0")
            with self.assertRaises(fand.ProbeError):
                fand.Prober(self.tree, self.pulse).run()
        self.assertEqual(self.pulses, [])

    def test_never_touches_a_graphics_card(self) -> None:
        self.tree.chip("hwmon5", "amdgpu", pwm1=50, pwm1_enable=2, fan1_input=900)
        self.assertEqual({r.chip for r in fand.Prober(self.tree, self.pulse).outputs()}, {"board"})

    def probe(self) -> tuple[int, str]:
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            status = fand.run_probe(self.tmp / "etc" / "fans.toml", self.tree, self.state,
                                    group=fand.grp.getgrgid(os.getgid()).gr_name, prober=fand.Prober(self.tree, self.pulse))
        return status, out.getvalue()

    def test_writes_a_config_that_the_service_accepts_and_never_replaces_one(self) -> None:
        self.tree.chip("hwmon6", "watch", fan1_input=2900, fan2_input=0)
        ro = self.tree.chip("hwmon7", "fixed", fan1_input=700, pwm1=90)
        (ro / "pwm1").chmod(0o444)
        status, text = self.probe()
        self.assertEqual(status, 0)
        self.assertIn("board (no device): fan1=900rpm fan2=800rpm pwm1=128/255", text)
        path = self.tmp / "etc" / "fans.toml"
        path.chmod(0o644)
        cfg = fand.load_config(path)
        self.assertEqual([(c.name, c.chip, c.pwm, c.fan, c.firmware_mode) for c in cfg.channels],
                         [("fan2", "board", 1, 2, BOARD), ("fan1", "board", 2, 1, BOARD),
                          ("watch-fan1", "watch", None, 1, None), ("fixed-fan1", "fixed", 1, 1, None)])
        self.assertEqual(cfg.profiles, fand.DEFAULT_PROFILES)
        s = fand.Service(cfg, self.tree, self.state, clock=lambda: self.now)
        s.start()
        s.tick()
        path.write_text("mine", encoding="utf-8")
        status, text = self.probe()
        self.assertEqual((status, path.read_text(encoding="utf-8")), (0, "mine"))
        self.assertIn("[[channels]]", text)


class TestInstall(Case):
    def test_the_service_file_stands_alone(self) -> None:
        """Only the standard library: it runs from its own copy, outside this package."""
        tree = ast.parse(Path(fand.__file__).read_text(encoding="utf-8"))
        names: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                names |= {a.name.split(".")[0] for a in node.names}
            elif isinstance(node, ast.ImportFrom):
                self.assertEqual(node.level, 0)
                names.add((node.module or "").split(".")[0])
        self.assertLessEqual(names, set(sys.stdlib_module_names) | {"__future__"})

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux hwmon")
    def test_without_root_it_only_prints_the_steps(self) -> None:
        ran: list[list[str]] = []
        lines = fans_install.install_fans(root=self.tmp / "root", is_root=False, run=lambda a: ran.append(a) or "")
        self.assertIn("nothing changed", lines[0])
        self.assertTrue(any(line.strip().startswith("sudo ") and line.endswith("install fans") for line in lines))
        self.assertEqual(ran, [])
        self.assertFalse((self.tmp / "root").exists())

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux hwmon")
    def test_as_root_it_writes_two_files_and_does_not_start_the_service(self) -> None:
        ran: list[list[str]] = []

        def run(argv: list[str]) -> str:
            ran.append(argv)
            return "3 12\n"

        root = self.tmp / "root"
        fans_install.install_fans(root=root, is_root=True, run=run)
        files = {str(p.relative_to(root)): p.stat().st_mode & 0o777 for p in root.rglob("*") if p.is_file()}
        self.assertEqual(files, {"usr/local/sbin/dasteam-fand": 0o755, "etc/systemd/system/dasteam-fand.service": 0o644})
        self.assertEqual((root / "usr/local/sbin/dasteam-fand").read_bytes(), Path(fand.__file__).read_bytes())
        self.assertEqual(ran[1:], [["systemctl", "daemon-reload"]])
        with self.assertRaisesRegex(RuntimeError, "is Python 3.10; the service needs 3.11"):
            fans_install.install_fans(root=self.tmp / "old", is_root=True, run=lambda a: "3 10\n")
        self.assertFalse((self.tmp / "old").exists())

    @unittest.skipUnless(sys.platform.startswith("linux"), "Linux hwmon")
    def test_a_unit_that_set_the_fans_is_stopped_and_disabled_first(self) -> None:
        ran: list[list[str]] = []

        def run(argv: list[str]) -> str:
            ran.append(argv)
            if argv[1] == "disable" and argv[2] == "transient.service":
                raise RuntimeError("Unit is transient")
            return "3 12"

        lines = fans_install.install_fans(replaces=["old-fans", "transient.service"], root=self.tmp / "root", is_root=True, run=run)
        self.assertEqual(ran[1:], [["systemctl", *a] for a in (
            ["stop", "old-fans.service"], ["disable", "old-fans.service"],
            ["stop", "transient.service"], ["disable", "transient.service"], ["daemon-reload"])])
        self.assertIn("disabled old-fans.service", lines)
        printed = "\n".join(fans_install.install_fans(replaces=["old-fans"], is_root=False))
        self.assertIn("install fans --replaces old-fans.service", printed)
        self.assertIn("stop and disable old-fans.service", printed)
        for bad in ("--now", "a b", "", "dasteam-fand"):
            with self.assertRaises(UsageError):
                fans_install.install_fans(replaces=[bad], is_root=False)

    def test_a_unit_that_cannot_be_stopped_ends_the_install(self) -> None:
        def run(argv: list[str]) -> str:
            if argv[1] == "stop":
                raise RuntimeError("no such unit")
            return "3 12"

        if sys.platform.startswith("linux"):
            with self.assertRaisesRegex(RuntimeError, "no such unit"):
                fans_install.install_fans(replaces=["x"], root=self.tmp / "root", is_root=True, run=run)
            self.assertFalse((self.tmp / "root").exists())

    def test_the_unit_runs_the_exit_rule_and_has_a_watchdog(self) -> None:
        unit = fans_install.UNIT_TEXT.splitlines()
        for line in ("Type=notify", "WatchdogSec=10", "RestartPreventExitStatus=78", "RuntimeDirectory=dasteam-fand",
                     "ExecStart=/usr/bin/python3 -I /usr/local/sbin/dasteam-fand run",
                     "ExecStopPost=/usr/bin/python3 -I /usr/local/sbin/dasteam-fand release --force"):
            self.assertIn(line, unit)
        self.assertLess(3 * fand.INTERVAL_S, 10)


class TestCommand(unittest.TestCase):
    def test_no_service_is_one_line(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, self.assertRaisesRegex(ServiceUnavailable, "no fan service at"):
            fans_cli.request(Path(tmp) / "none.sock", {"cmd": "status"})

    def test_status_says_when_the_hot_rule_acts(self) -> None:
        status = {"mode": "control", "profile": "quiet", "channels": [], "alerts": [], "last_event": None,
                  "temperature": {"source": "cputemp/Tctl", "raw": 61.0, "smoothed": 60.5}}
        for limits, text in (
            ({"hot_c": 80.0, "hot_after_s": 4.0, "critical_over_c": 2.5}, "full speed after 4 s at 80 C, at once at 82.5 C"),
            ({"hot_c": 88.0, "hot_after_s": 0.0, "critical_over_c": 5.0}, "full speed at once at 88 C"),
            ({"hot_c": 88.0}, "full speed at once at 88 C"),  # a service of before these limits
        ):
            with self.subTest(limits=limits):
                self.assertEqual(fans_cli.render_status({**status, "limits": limits}, 0.0),
                                 f"profile quiet  cputemp/Tctl 61 C (30 s mean 60.5 C, {text})")

    def test_points(self) -> None:
        self.assertEqual(fans_cli.parse_points_args(["45:35", "87:100"]), [[45, 35], [87, 100]])
        for bad in ("45", "45:", "a:b"):
            with self.assertRaises(UsageError):
                fans_cli.parse_points_args([bad])

    def test_probe_runs_the_installed_copy_as_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaisesRegex(UsageError, "not installed"):
                fans_cli.probe_command(Path(tmp) / "none")
            program = Path(tmp) / "dasteam-fand"
            program.touch()
            with mock.patch.object(os, "geteuid", return_value=1000):
                argv = fans_cli.probe_command(program)
            self.assertEqual(argv[:5], ["sudo", "/usr/bin/python3", "-I", str(program), "probe"])


if __name__ == "__main__":
    unittest.main()
