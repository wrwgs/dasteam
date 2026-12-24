# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The model's status in plain words (`queue.model_status`) and the trainer's status file
(`queue.train_status`), on synthetic data."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from dasteam.machine_names import MachineNames
from dasteam.queue.eventlog import QueueTrainLog
from dasteam.queue.model_status import panel, reading, text_lines, top_line, training, verdict
from dasteam.queue.train_status import StatusReader, TrainStatus, read_status, recover_from_train_log, status_path

TZ = "America/Los_Angeles"
# 2026-12-13 23:40:00 PST; the morning's times below are of the same day.
NOW = 1797234000.0
H = 3600.0


def cell(median: float, cov: float) -> dict[str, float]:
    return {"median": median, "mean": median, "cov": cov}


def group(n: int, model: list[tuple[float, float]], default: list[tuple[float, float]]) -> dict[str, object]:
    keys = ("peak", "cpu", "rem")
    return {"n": n, "model": {k: cell(*v) for k, v in zip(keys, model)},
            "default": {k: cell(*v) for k, v in zip(keys, default)}}


SUMMARY = {
    "hour": {"all": group(812, [(0.21, 0.79), (0.30, 0.91), (12.0, 0.82)], [(0.35, 0.99), (0.31, 0.60), (24.0, 0.69)]),
             "allegro": group(500, [(0.2, 0.8), (0.3, 0.9), (10.0, 0.8)], [(0.3, 0.9), (0.3, 0.6), (20.0, 0.7)]),
             "moderato": group(312, [(0.2, 0.8), (0.3, 0.9), (10.0, 0.8)], [(0.3, 0.9), (0.3, 0.6), (20.0, 0.7)])},
    "day": {"all": group(20000, [(0.2, 0.86), (0.3, 0.9), (11.0, 0.84)], [(0.3, 0.98), (0.3, 0.6), (20.0, 0.7)])},
}
SHADOWING = {"setting": "default", "per_machine": False, "predictor": "default", "steps": 5433,
             "written_at": NOW - 8}
STATUS = {"version": 1, "written_at": NOW - 8, "born": NOW - 5 * H, "runs": 52426,
          "by_machine": {"allegro": 29745, "moderato": 22681}, "excluded": {"moderato": 27380},
          "exclude": {"moderato": 1797152602.0},  # 2026-12-13T01:03:22-08:00
          "first_start": 1797169206.978,  # 05:40:06 PST
          "last_start": NOW - 60, "steps": 5433, "last_step_at": NOW - 8, "loss": 0.0815,
          "loss_hourly": [[NOW - 2 * H - (NOW % H), 0.5, 5], [NOW - (NOW % H), 0.3, 3]], "half_life_h": None,
          "recovered": None}


class TestVerdict(unittest.TestCase):
    def test_colour_classes_of_a_share_against_the_90_percent_target(self) -> None:
        cases = {0.99: "over", 0.97: "over", 0.969: "good", 0.90: "good", 0.85: "good", 0.849: "fair", 0.70: "fair",
                 0.699: "poor", 0.0: "poor", None: "none"}
        self.assertEqual({s: verdict(s) for s in cases}, cases)

    def test_plain_reading_of_a_row(self) -> None:
        self.assertEqual(reading("rem", cell(10.0, 0.9), cell(20.0, 0.6)),
                         "Model is 2x closer than the default; the model's high estimate holds about as often as intended.")
        self.assertEqual(reading("peak", cell(0.5, 0.75), cell(0.2, 0.95)),
                         "Default is 2.5x closer than the model; the model's high estimate is exceeded a little too often.")
        self.assertEqual(reading("cpu", cell(0.3, 0.99), cell(0.32, 0.5)),
                         "Model and default are about equally close; the model's high estimate is higher than needed.")
        self.assertEqual(reading("cpu", cell(0.0, 0.2), cell(0.1, 0.5)),
                         "Model is much closer than the default; the model's high estimate is exceeded too often.")


class TestPanel(unittest.TestCase):
    def setUp(self) -> None:
        hourly = [{"t": NOW - (NOW % H) - (23 - i) * H, "n": 0 if i < 20 else 10,
                   "model": None if i < 20 else [0.8, 0.9, 0.85], "default": None if i < 20 else [0.99, 0.6, 0.7]}
                  for i in range(24)]
        self.p = panel(SHADOWING, SUMMARY, hourly, STATUS, NOW - 4 * H, NOW, TZ)

    def test_state_accuracy_trend_and_training(self) -> None:
        p = self.p
        self.assertEqual((p["state"], p["badge"]), ("shadowing", "SHADOWING"))
        self.assertEqual(p["sentence"], "The model predicts every job; the default estimator still decides.")
        self.assertEqual(p["since_text"], "Live since Dec 13 19:40")
        hour = p["windows"]["hour"]
        self.assertEqual((hour["name"], hour["n"], [g["name"] for g in hour["groups"]]),
                         ("Last hour", 812, ["All machines", "allegro", "moderato"]))
        peak, cpu, rem = hour["groups"][0]["rows"]
        self.assertEqual((peak["label"], peak["model"]["error"], peak["model"]["pct"], peak["model"]["verdict"]),
                         ("Peak memory", "0.21 GiB", "79%", "fair"))
        self.assertEqual((peak["default"]["verdict"], peak["default"]["word"]), ("over", "over-reserves"))
        self.assertEqual((cpu["model"]["error"], cpu["model"]["word"], cpu["default"]["verdict"]), ("0.30 cores", "on target", "poor"))
        self.assertEqual((rem["model"]["error"], rem["default"]["error"]), ("12 s", "24 s"))
        self.assertTrue(rem["reading"].startswith("Model is 2x closer than the default"))
        self.assertEqual(list(p["windows"]["day"]["groups"][0]["rows"][0]["model"]), ["error", "share", "pct", "verdict", "word"])
        # The page's chip names no state (its dot does, and the hover title); the terminal line keeps the word.
        self.assertEqual(p["chip"]["text"], "Model · peak 79% · CPU 91% · time 82%")
        self.assertEqual(p["chip"]["terminal"], "Model · shadowing · peak 79% · CPU 91% · time 82%")
        self.assertEqual(p["chip"]["compact"], "Model 79 · 91 · 82%")
        self.assertTrue(p["chip"]["title"].startswith("Shadowing: The model predicts every job; the default estimator still decides."))
        self.assertEqual([r["label"] for r in p["trend"]["rows"]], ["Peak memory", "CPU", "Remaining time"])
        self.assertEqual(p["trend"]["rows"][1]["model"][-1], 0.9)
        self.assertIsNone(p["trend"]["rows"][1]["default"][0])
        t = p["training"]
        self.assertEqual(t["lines"], ["Trained on 52,426 runs from Dec 13 05:40 to now; moderato before Dec 13 01:03 left out.",
                                      "Updated 8 s ago, learning continuously."])
        self.assertEqual(t["by_machine"], {"allegro": 29745, "moderato": 22681})
        self.assertEqual((t["loss"][21], t["loss"][23], t["loss"][22]), (0.1, 0.1, None))
        self.assertIn(["weights steps", "5,433"], p["details"])

    def test_the_states(self) -> None:
        st = lambda info: panel(info, {}, [], None, None, NOW, TZ)  # noqa: E731
        self.assertEqual(st({**SHADOWING, "setting": "model", "predictor": "model"})["badge"], "ACTIVE")
        self.assertEqual(st({**SHADOWING, "setting": "model", "predictor": "model"})["sentence"],
                         "The model decides memory and time estimates.")
        self.assertEqual(st({**SHADOWING, "setting": "model", "predictor": "model", "memory_predictor": "model"})["sentence"],
                         "The model decides memory and time estimates.")
        self.assertIn(["memory predictor", "model"],
                      st({**SHADOWING, "setting": "model", "predictor": "model", "memory_predictor": "model"})["details"])
        hist_mem = panel({**SHADOWING, "setting": "model", "predictor": "model", "memory_predictor": "history"},
                         SUMMARY, [], None, None, NOW, TZ)
        self.assertEqual((hist_mem["state"], hist_mem["badge"]), ("active", "ACTIVE"))
        self.assertEqual(hist_mem["sentence"], "The model decides CPU and time estimates; history decides memory.")
        self.assertIn(["memory predictor", "history"], hist_mem["details"])
        self.assertTrue(hist_mem["chip"]["title"].startswith(
            "Active: The model decides CPU and time estimates; history decides memory."))
        self.assertTrue(text_lines(hist_mem)[0].startswith(
            "Model: ACTIVE. The model decides CPU and time estimates; history decides memory."))
        self.assertEqual(st({**SHADOWING, "setting": "model", "reason": "weights absent"})["state"], "not-ready")
        uncal = st({**SHADOWING, "setting": "model", "predictor": "default", "reason": "uncalibrated: 12 of 50 runs"})
        self.assertEqual((uncal["state"], uncal["badge"]), ("not-ready", "NOT READY"))
        self.assertIn("uncalibrated: 12 of 50 runs", uncal["sentence"])
        self.assertIn(["not planning", "uncalibrated: 12 of 50 runs"], uncal["details"])
        self.assertEqual(st({k: v for k, v in SHADOWING.items() if k not in ("steps", "written_at")})["state"], "off")
        empty = st(SHADOWING)
        self.assertEqual((empty["chip"], empty["windows"], empty["training"], empty["since_text"]), (None, {}, None, None))

    def test_training_window_without_recent_steps_and_with_a_recency_setting(self) -> None:
        t = training({**STATUS, "last_step_at": NOW - 2 * H, "last_start": NOW - 3 * H, "half_life_h": 12.0,
                      "exclude": {"mac2": None}, "runs": 52500}, NOW, TZ)
        self.assertEqual(t["lines"], ["Trained on 52,500 runs from Dec 13 05:40 to Dec 13 20:40; mac2 entirely left out.",
                                      "Updated 2 h ago; no new runs learned since.",
                                      "Recent runs count more: a run's weight halves every 12 h."])
        self.assertEqual(t["by_machine"]["machine not recorded"], 74)

    def test_queue_predictor_text_and_top_line(self) -> None:
        lines = text_lines(self.p)
        self.assertEqual(lines[:8], [
            "Model: SHADOWING. The model predicts every job; the default estimator still decides. Live since Dec 13 19:40.",
            "  Last hour, 812 runs scored. High estimate holds: share of runs whose real value stayed at or below it (target 90%).",
            "  All machines (812 runs):",
            "                    Typical error             High estimate holds",
            "                    model        default      model               default",
            "    Peak memory     0.21 GiB     0.35 GiB     79% a little low    99% over-reserves",
            "    CPU             0.30 cores   0.31 cores   91% on target       60% too low",
            "    Remaining time  12 s         24 s         82% a little low    69% too low",
        ])
        self.assertEqual(lines[8], "    Peak memory: Model is 1.7x closer than the default; "
                                   "the model's high estimate is exceeded a little too often.")
        self.assertEqual(lines[-2:], [
            "  Training: Trained on 52,426 runs from Dec 13 05:40 to now; moderato before Dec 13 01:03 left out. "
            "Updated 8 s ago, learning continuously.",
            "    Runs per machine: allegro 29,745, moderato 22,681"])
        self.assertEqual(sum(1 for x in text_lines(self.p, machines=True) if x.endswith(" runs):")), 3)
        self.assertIn("  Last day, 20,000 runs scored.", text_lines(self.p, window="day")[1])
        self.assertEqual(top_line(self.p), "  Model · shadowing · peak 79% · CPU 91% · time 82% within the high estimate "
                                           "(target 90%) · 812 runs scored")


class TestTrainStatus(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.home = Path(self._td.name)

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_counts_window_loss_by_hour_and_the_file(self) -> None:
        st = TrainStatus(exclude={"moderato": 100.0})
        st.learned("allegro", 500.0, 0.4, NOW - 2 * H)
        st.learned("moderato", 300.0, 0.2, NOW - 2 * H + 1)
        st.learned("allegro", 900.0, 0.1, NOW)
        st.left_out("moderato")
        st.saved(7, NOW, 0.1)
        st.learned("allegro", 950.0, 0.3, NOW - 30 * H + 4 * H)  # never older than LOSS_HOURS kept
        path = status_path(self.home, "qm")
        st.write(path, NOW)
        d = read_status(path)
        assert d is not None
        self.assertEqual((d["runs"], d["by_machine"], d["excluded"], d["first_start"], d["last_start"]),
                         (4, {"allegro": 3, "moderato": 1}, {"moderato": 1}, 300.0, 950.0))
        self.assertEqual((d["born"], d["steps"], d["last_step_at"], d["loss"]), (NOW, 7, NOW, 0.1))
        self.assertEqual([b[2] for b in d["loss_hourly"]], [2, 1, 1])
        self.assertEqual(TrainStatus.from_dict(d).to_dict(NOW), d)
        reader = StatusReader(path)
        self.assertEqual(reader()["runs"], 4)
        st.learned("allegro", 960.0, 0.3, NOW)
        st.write(path, NOW + 1)
        self.assertEqual(reader()["runs"], 5)  # a changed file is read again
        path.write_text('{"version": 99}')
        self.assertIsNone(read_status(path))

    def test_recovered_from_the_trainer_log(self) -> None:
        logs = self.home / "logs"
        log = QueueTrainLog(logs, "qm")
        log.line(NOW - 9 * H, phase="init", event="start", covered_from=NOW - 20 * H)
        log.line(NOW - 8 * H, phase="init", event="end", steps=100, used={"allegro": 40, "moderato": 10},
                 excluded={"moderato": 10})
        log.line(NOW - 7 * H, phase="init", event="start", covered_from=NOW - 19 * H)
        log.line(NOW - 6 * H, phase="init", event="end", steps=120, used={"allegro": 45, "moderato": 12},
                 excluded={"moderato": 10})
        log.line(NOW - 2 * H, phase="online", runs=2, steps=122, loss=0.5)
        log.line(NOW - 1, phase="online", runs=1, steps=123, loss=0.2)
        st = recover_from_train_log(logs, "qm", 123, MachineNames())
        assert st is not None
        self.assertEqual((st.born, st.runs, st.by_machine, st.first_start, st.steps, st.last_step_at, st.loss),
                         (NOW - 6 * H, 60, {"allegro": 45, "moderato": 12}, NOW - 19 * H, 123, NOW - 1, 0.2))
        self.assertEqual((st.recovered, st.excluded, len(st.loss_hourly)), ("trainer log", {"moderato": 10}, 2))
        self.assertEqual(recover_from_train_log(logs, "qm", 110, MachineNames()).born, NOW - 8 * H)  # weights of the first pass
        self.assertIsNone(recover_from_train_log(logs, "qm", 50, MachineNames()))
        self.assertIsNone(recover_from_train_log(logs, "other", 123, MachineNames()))
        self.assertTrue(json.dumps(st.to_dict(NOW)))


if __name__ == "__main__":
    unittest.main()
