"""Shadow predictions: the model's roll over a run, and the dispatcher logging the model's and the
default's predictions next to each outcome, deciding nothing."""

from __future__ import annotations

import contextlib
import io
import json
import math
import os
import random
import statistics
import struct
import sys
import tempfile
import time
import unittest
from dataclasses import astuple
from pathlib import Path

from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.metrics import HostSampler
from dasteam.queue import cli as queue_cli
from dasteam.queue.eventlog import QueueShadowLog
from dasteam.queue.calibration import CAL_LEVEL, CAL_MIN_RUNS, CAL_OUTPUTS, CAL_WINDOW_S, Calibrator, calibrated
from dasteam.queue.shadow import ShadowScore, accuracy_lines
from dasteam.queue.train_status import TrainStatus, status_path
from dasteam.tui import top
from dasteam.tui.snapshot import collect
from dasteam.queue import source
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import normalize_cmd_tokens, size_inputs, validate_manifest
from dasteam.queue.model_weights import Dims, ModelWeights, write_weights
from dasteam.queue.predictor import DefaultPredictor, ModelPredictor, ShardQuery, default_estimate, weights_path
from dasteam.queue.runrecord import start_default
from dasteam.queue.runstore import RunStoreReader, runs_path
from dasteam.queue.scheduler import History
from dasteam.store.db import LocalStore
from cluster import COORDINATOR, Cluster
from test_git_source import commit_workspace

TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
D = (1.5, 3.0, 2.0, 40.0)  # a default's estimate: typical and high peak GiB, cores, expected s


def _params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


COORDINATOR = "coordinator"  # the coordinator's build server (`Cluster`), where the shards run

class TestRoll(unittest.TestCase):
    def test_roll_is_the_forward_pass_along_the_run(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            path = Path(td) / "w.bin"
            # biases high enough that the outputs are positive (expm1 of a clamped 0 says nothing)
            p = _params(TINY, 8)
            write_weights(path, TINY, p, written_at=0.0, steps=1)
            w = ModelWeights(path)
            try:
                me, nbs = ("cargo", "build", "-p", "<N>"), [("lake", "build"), ("make",)]
                got = w.roll(me, "rust", nbs, "allegro", D, (4, 1 << 20), points=4)
                sets = lambda t: [(me, "rust", t, D, (4, 1 << 20)), *[(nb, None, 0.0, (0.0,) * 4, None) for nb in nbs]]  # noqa: E731
                first = w.predict(sets(0.0), "allegro")[0]
                self.assertEqual(got[4:8], first[4:8])  # remaining time and peak over the run: at the start
                rows = [w.predict(sets(first[4] * i / 4), "allegro")[0] for i in range(4)]
                want = (sum(r[0] for r in rows) / 4, max(r[1] for r in rows), sum(r[2] for r in rows) / 4,
                        sum(r[3] for r in rows) / 4)
                for a, b in zip(got[:4], want):
                    self.assertAlmostEqual(a, b, places=12)
                alone = w.roll(me, None, [], "allegro", D, None, points=1)
                self.assertEqual(alone[4:6], w.predict([(me, None, 0.0, D, None)], "allegro")[0][4:6])
            finally:
                w.close()


def _p(hi: float, lo: float = 0.1) -> list[float]:
    """A prediction P whose high peak, CPU and remaining time are all `hi`, typical all `lo`."""
    return [lo, hi, lo, hi, lo, hi, lo, hi]


class TestCalibrator(unittest.TestCase):
    def test_the_margin_covers_the_level_of_the_window_in_log1p_units(self) -> None:
        cal = Calibrator(window_s=100.0, min_runs=9, level=0.9)
        # outcomes 1..10 against a raw high of 1: scores log1p(k) - log1p(1); ceil(11 * 0.9) = 10:
        # the 10th smallest, the largest; per output (peak from the outcome's first, CPU second,
        # remaining time third)
        for k in range(1, 11):
            cal.add(float(k), _p(1.0), (float(k), 2.0 * k, 3.0 * k))
        m = cal.margins(10.0)
        assert m is not None
        want = [math.log1p(10.0) - math.log1p(1.0), math.log1p(20.0) - math.log1p(1.0), math.log1p(30.0) - math.log1p(1.0)]
        for a, b in zip(m, want):
            self.assertAlmostEqual(a, b)
        got = cal.apply(_p(1.0), 10.0)
        self.assertAlmostEqual(got[7], 10.0)  # peak high: covers every outcome of the window
        self.assertAlmostEqual(got[3], 20.0)
        self.assertAlmostEqual(got[5], 30.0)
        self.assertEqual(got[0::2], (0.1,) * 4)  # typical values untouched
        # 20 runs: ceil(21 * 0.9) = 19th smallest; an over-covering raw high gets a negative margin
        cal = Calibrator(window_s=1000.0, min_runs=9, level=0.9)
        for k in range(1, 21):
            cal.add(float(k), _p(100.0), (float(k),) * 3)
        m = cal.margins(20.0)
        assert m is not None
        self.assertAlmostEqual(m[0], math.log1p(19.0) - math.log1p(100.0))
        self.assertAlmostEqual(cal.apply(_p(100.0), 20.0)[7], 19.0)
        covered = sum(1 for k in range(1, 21) if k <= cal.apply(_p(100.0), 20.0)[7] + 1e-9)
        self.assertEqual(covered, 19)  # the level, over the window

    def test_only_runs_ended_by_now_and_inside_the_window_count(self) -> None:
        cal = Calibrator(window_s=100.0, min_runs=3, level=0.5)
        for t in (10.0, 20.0, 30.0):
            cal.add(t, _p(1.0), (1.0, 1.0, 1.0))  # score 0
        cal.add(40.0, _p(1.0), (99.0, 99.0, 99.0))  # ends at 40: not known at 35
        self.assertEqual(cal.margins(35.0), (0.0, 0.0, 0.0))
        self.assertEqual(cal.margins(39.999), (0.0, 0.0, 0.0))
        m = cal.margins(40.0)  # 4 runs, ceil(5 * 0.5) = 3rd smallest: still 0; level 0.9 would take 99's
        self.assertEqual(m, (0.0, 0.0, 0.0))
        self.assertEqual(cal.margins(115.0), (0.0, 0.0, 0.0))  # 10 aged out: 20, 30, 40 left
        self.assertIsNone(cal.margins(125.0))  # 20 aged out too: 2 runs left, fewer than 3
        self.assertEqual(len(cal), 2)
        self.assertEqual(calibrated(_p(1.0), None), tuple(_p(1.0)))
        self.assertIsNone(Calibrator(min_runs=CAL_MIN_RUNS).margins(0.0))
        self.assertEqual((CAL_WINDOW_S, CAL_LEVEL), (7200.0, 0.9))

    def test_a_high_estimate_is_never_moved_below_the_typical_one(self) -> None:
        self.assertEqual(calibrated([0.5, 1.0, 0.5, 1.0, 0.5, 1.0, 0.5, 1.0], (-5.0, -5.0, -5.0))[1::2],
                         (1.0, 0.5, 0.5, 0.5))  # memory (index 1) is not calibrated


class TestShadowLog(unittest.TestCase):
    def run_two(self, td: str, *, shadow: bool, weights: bool, shards: list[dict] | None = None,
                version: int | None = None, predictor: str = "default",
                workload_shadow: bool = False) -> tuple[Path, list[dict], dict, str]:
        """Real ticks of a dispatcher and the coordinator's build server until the job is done; the
        dispatcher stays as `self.disp`."""
        ws = Path(td) / "ws"
        ws.mkdir()
        git_root = Path(td) / "git"
        cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
        qcfg = QueueConfig(name="testq", mem_reserve_gib=0.0, mem_kill_gib=0.0, predictor_shadow=shadow,
                           predictor=predictor, workload_reservation_shadow=workload_shadow, git_root=str(git_root))
        cfg.queues["testq"] = qcfg
        if weights:
            cfg.home.mkdir(parents=True, exist_ok=True)
            path = weights_path(cfg.home, "testq")
            write_weights(path, TINY, _params(TINY, 9), written_at=time.time(), steps=11)
            if version is not None:  # a file as an older trainer wrote it
                raw = bytearray(path.read_bytes())
                raw[8:12] = struct.pack("<I", version)
                path.write_bytes(bytes(raw))
        if shards is None:
            shards = [{"id": f"s{i}", "kind": "task", "cmd": [sys.executable, "-c", f"import time; time.sleep(1.{i})"],
                       "cores": 1, "expected_s": 2.0, "after": []} for i in range(2)]
        m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": shards}, queue_cfg=qcfg)
        size_inputs(m)  # as `queue submit` does
        snap = commit_workspace(ws, git_root, m)
        store = LocalStore(cfg)
        store.submit_job(job_id="job-shadow", queue_name="testq", who="Alice", team="default", prio="medium",
                         label="run", manifest=m)
        source.promote(git_root, snap, "job-shadow")
        err = io.StringIO()
        with contextlib.redirect_stderr(err), Cluster(store, cfg, Path(td), queue_name="testq") as c:
            self.disp = c.disp
            c.run("job-shadow")
        path = cfg.logs_dir / "queue-testq-shadow.jsonl"
        lines = [json.loads(x) for x in path.read_text().splitlines()] if path.exists() else []
        return cfg.home, lines, m, err.getvalue()

    def test_each_outcome_is_logged_next_to_both_predictions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home, lines, m, err = self.run_two(td, shadow=True, weights=True)
            self.assertIn("queue testq: shadow predictions logged", err)
            self.assertEqual(sorted(x["shard"] for x in lines), ["s0", "s1"])
            w = ModelWeights(weights_path(home, "testq"))
            try:
                specs = {s["id"]: s for s in m["shards"]}
                cfg = load_config(home=home, allow_unsafe_fs=True)
                starts = self.start_defaults(cfg.logs_dir)
                for x in lines:
                    self.assertEqual((x["job"], x["attempt"], x["machine"], x["state"], x["steps"]),
                                     ("job-shadow", 1, COORDINATOR, "done", 11))
                    self.assertEqual(len(x["actual"]), 4)
                    self.assertGreater(x["actual"][3], 1.0)  # wall seconds
                    toks = normalize_cmd_tokens(specs[x["shard"]]["cmd"])
                    # alone, or beside the other when it started while the other ran; the default's
                    # estimate as input, as its start event records it for training
                    d_in = default_estimate(History([]), specs[x["shard"]])
                    self.assertEqual(starts[x["shard"]], d_in)
                    nbs = [normalize_cmd_tokens(specs[o]["cmd"]) for o in specs if o != x["shard"]]
                    rolls = [[round(v, 4) for v in w.roll(toks, None, n, COORDINATOR, d_in, None)] for n in ([], nbs)]
                    self.assertIn(x["model"], rolls)
                    d = DefaultPredictor(History([])).shard_need(ShardQuery(specs[x["shard"]], tuple(toks), 0.0))
                    self.assertEqual(x["default"], [round(v, 4) for v in (d.mem_gib, d.mem_hi_gib, d.cores, d.cores_hi,
                                                                          d.remaining_s, d.remaining_hi_s, d.peak_gib,
                                                                          d.peak_hi_gib)])
                    self.assertEqual(len(x["model"]), 8)
            finally:
                w.close()

    @staticmethod
    def start_defaults(logs: Path) -> dict[str, tuple[float, ...] | None]:
        """The default's estimate each shard's start event recorded, by shard."""
        out = {}
        for raw in (logs / "queue-testq.jsonl").read_text().splitlines():
            ev = json.loads(raw)
            if ev.get("ev") == "start":
                out[ev["shard"]] = start_default(ev)
        return out

    def test_the_default_estimate_as_input_is_the_history_before_the_start(self) -> None:
        # real ticks: a and b (the same command) start together, c after a, d after c. Each start's
        # estimate knows exactly the runs of the command that ended before the tick it started in
        # (the history the tick plans with), never its own run nor one ending later: a's and b's
        # the declared 9 s, d's at least a's and b's; the model's input at the start is that
        # estimate, and the stored run carries it for training
        sleep = [sys.executable, "-c", "import time; time.sleep(1.2)"]
        spec = {"kind": "task", "cmd": sleep, "cores": 1, "expected_s": 9.0}
        shards = [{"id": "a", **spec, "after": []}, {"id": "b", **spec, "after": []}, {"id": "c", **spec, "after": ["a"]},
                  {"id": "d", **spec, "after": ["c"]}]
        with tempfile.TemporaryDirectory() as td:
            home, lines, m, err = self.run_two(td, shadow=True, weights=True, shards=shards)
            self.assertEqual(sorted(x["shard"] for x in lines), ["a", "b", "c", "d"])
            cfg = load_config(home=home, allow_unsafe_fs=True)
            starts = self.start_defaults(cfg.logs_dir)
            evs = [json.loads(x) for x in (cfg.logs_dir / "queue-testq.jsonl").read_text().splitlines()]
            start_t = {e["shard"]: e["t"] for e in evs if e.get("ev") == "start"}
            ends = [(e["t"], e["wall_s"]) for e in evs if e.get("ev") == "end"]
            for shard, t in start_t.items():
                before = sorted(w for te, w in ends if te < t)
                want = 9.0 if not before else max(1.0, statistics.median(before))
                self.assertAlmostEqual(starts[shard][3], want, delta=0.1, msg=shard)
            self.assertEqual(starts["a"][3], 9.0)
            self.assertLess(starts["d"][3], 9.0)  # learned from a's and b's runs
            with RunStoreReader(runs_path(home, "testq")) as rd:
                stored = sorted(r.default for r in rd)
            self.assertEqual(stored, sorted(starts.values()))
            w = ModelWeights(weights_path(home, "testq"))
            try:
                toks = normalize_cmd_tokens(sleep)
                for x in lines:
                    rolls = [[round(v, 4) for v in w.roll(toks, None, [toks] * k, COORDINATOR, starts[x["shard"]],
                                                          None)]
                             for k in range(4)]
                    self.assertIn(x["model"], rolls)
            finally:
                w.close()

    def test_weights_of_the_previous_format_log_nothing_and_fail_no_tick(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _, lines, _, err = self.run_two(td, shadow=True, weights=True, version=4)  # no input size as input
            self.assertEqual(lines, [])
            self.assertEqual(err.count("shadow predictions not logged (weights invalid: unknown format version 4)"), 1)
            self.assertNotIn("shadow prediction failed", err)

    def test_the_shadow_rolls_with_the_input_size_taken_at_submit(self) -> None:
        # real ticks: a shard naming inputs is rolled with their size from its spec (files,
        # bytes), a shard naming none with the missing-size indicator
        with tempfile.TemporaryDirectory() as td:
            data = Path(td) / "data"
            data.mkdir()
            (data / "a.bin").write_bytes(b"a" * (3 << 20))
            (data / "b.bin").write_bytes(b"b" * 1000)
            shards = [{"id": "s0", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(1.0)"],
                       "cores": 1, "expected_s": 2.0, "inputs": [str(data / "a.bin"), str(data / "b.bin")], "after": []},
                      {"id": "s1", "kind": "task", "cmd": [sys.executable, "-c", "import time; time.sleep(1.1)"],
                       "cores": 1, "expected_s": 2.0, "after": []}]
            home, lines, m, err = self.run_two(td, shadow=True, weights=True, shards=shards)
            self.assertNotIn("failed", err)
            specs = {s["id"]: s for s in m["shards"]}
            self.assertEqual(specs["s0"]["inputs_size"], {"files": 2, "bytes": (3 << 20) + 1000, "unknown": 0})
            self.assertNotIn("inputs_size", specs["s1"])
            self.assertEqual(sorted(x["shard"] for x in lines), ["s0", "s1"])
            machine = COORDINATOR
            w = ModelWeights(weights_path(home, "testq"))
            try:
                for x in lines:
                    spec = specs[x["shard"]]
                    toks = normalize_cmd_tokens(spec["cmd"])
                    d_in = default_estimate(History([]), spec)
                    nbs = [normalize_cmd_tokens(specs[o]["cmd"]) for o in specs if o != x["shard"]]

                    def rolls(size: tuple[int, int] | None) -> list[list[float]]:
                        return [[round(v, 4) for v in w.roll(toks, None, n, machine, d_in, size)] for n in ([], nbs)]

                    if x["shard"] == "s0":
                        self.assertIn(x["model"], rolls((2, (3 << 20) + 1000)))
                        self.assertNotIn(x["model"], rolls(None))
                    else:
                        self.assertIn(x["model"], rolls(None))
            finally:
                w.close()

    def test_the_dispatcher_calibrates_on_the_window_it_reads_from_the_log(self) -> None:
        # real ticks: a shadow log of CAL_MIN_RUNS + 10 runs scored in the last minutes whose raw
        # high estimates (1) missed every outcome (2 G, 3 cores, 4 s); the dispatcher's lines carry
        # the raw roll and the model calibrated by the margin of that window; a line older than the
        # window and a cancelled run do not count
        with tempfile.TemporaryDirectory() as td:
            logs = Path(td) / "home" / "logs"
            log = QueueShadowLog(logs, "testq")
            now = time.time()
            log.line(now - CAL_WINDOW_S - 60.0, job="old", shard="o", attempt=1, machine="m", state="done", steps=1,
                     actual=[0.1, 500.0, 500.0, 500.0], model=_p(1.0), default=_p(1.0))
            log.line(now - 30.0, job="c", shard="c", attempt=1, machine="m", state="cancelled", steps=1,
                     actual=[0.1, 500.0, 500.0, 500.0], model=_p(1.0), raw=_p(1.0), default=_p(1.0))
            for i in range(CAL_MIN_RUNS + 10):
                log.line(now - 300.0 + i, job="w", shard=f"w{i}", attempt=1, machine="m", state="done", steps=1,
                         actual=[0.1, 2.0, 3.0, 4.0], model=_p(9.0), raw=_p(1.0), default=_p(1.0))
            _, lines, _, err = self.run_two(td, shadow=True, weights=True)
            lines = [x for x in lines if x["job"] == "job-shadow"]
            self.assertNotIn("failed", err)
            self.assertEqual(sorted(x["shard"] for x in lines), ["s0", "s1"])
            margin = [math.log1p(v) - math.log1p(1.0) for v in (2.0, 3.0, 4.0)]
            for x in lines:
                self.assertEqual(len(x["raw"]), 8)
                for (_, hi, _), m in zip([("peak", 7, 0), ("cpu", 3, 1), ("rem", 5, 2)], margin):
                    want = max(x["raw"][hi - 1], math.expm1(math.log1p(x["raw"][hi]) + m))
                    self.assertAlmostEqual(x["model"][hi], want, delta=2e-4)
                self.assertEqual(x["model"][0::2], x["raw"][0::2])

    @staticmethod
    def calibration_window(td: str, now: float) -> list[float]:
        """A shadow log of CAL_MIN_RUNS + 10 runs scored in the last minutes whose raw high
        estimates (1) missed every outcome (2 G, 3 cores, 4 s): the margins of that window."""
        log = QueueShadowLog(Path(td) / "home" / "logs", "testq")
        for i in range(CAL_MIN_RUNS + 10):
            log.line(now - 300.0 + i, job="w", shard=f"w{i}", attempt=1, machine="m", state="done", steps=1,
                     actual=[0.1, 2.0, 3.0, 4.0], model=_p(9.0), raw=_p(1.0), default=_p(1.0))
        return [math.log1p(v) - math.log1p(1.0) for v in (2.0, 3.0, 4.0)]

    def test_the_model_predictor_applies_the_shadows_margins(self) -> None:
        # real ticks with predictor = model and the shadow on: the dispatcher's predictor is the
        # model, and its high estimates are the raw forward pass moved by the margins of the one
        # calibrator the shadow applies and adds to: for each run, at its start, the margin of its
        # shadow line; after the runs, the window's (whose two new runs do not move the quantile)
        with tempfile.TemporaryDirectory() as td:
            margin = self.calibration_window(td, time.time())
            home, lines, m, err = self.run_two(td, shadow=True, weights=True, predictor="model")
            lines = [x for x in lines if x["job"] == "job-shadow"]
            self.assertNotIn("failed", err)
            self.assertEqual(sorted(x["shard"] for x in lines), ["s0", "s1"])
            switch = self.disp._predictor_switch
            self.assertIs(self.disp._shadow.calibrator, switch.calibrator)
            self.assertEqual(len(switch.calibrator), CAL_MIN_RUNS + 10 + 2)
            cfg = load_config(home=home, allow_unsafe_fs=True)
            evs = [json.loads(x) for x in (cfg.logs_dir / "queue-testq.jsonl").read_text().splitlines()]
            start_t = {e["shard"]: e["t"] for e in evs if e.get("ev") == "start"}
            specs = {s["id"]: s for s in m["shards"]}
            machine = COORDINATOR
            w = ModelWeights(weights_path(home, "testq"))
            try:
                def needs(spec: dict, t: float) -> tuple[tuple[float, ...], tuple[float, ...]]:
                    toks = tuple(normalize_cmd_tokens(spec["cmd"]))
                    pred = switch.predictor(History([]), t)
                    self.assertIsInstance(pred, ModelPredictor)
                    got = astuple(pred.need([ShardQuery(spec, toks, 0.0)], machine)[0])
                    raw = w.predict([(toks, None, 0.0, default_estimate(History([]), spec), None)], machine)[0]
                    return got, raw

                for x in lines:
                    got, raw = needs(specs[x["shard"]], start_t[x["shard"]])
                    self.assertEqual(got[0::2], raw[0::2])  # the typical estimates are not calibrated
                    self.assertEqual(got[1], raw[1])  # nor the memory's high one
                    for _, hi, _ in CAL_OUTPUTS:  # the margin of the shadow line of the same run
                        self.assertAlmostEqual(math.log1p(got[hi]) - math.log1p(raw[hi]),
                                               math.log1p(x["model"][hi]) - math.log1p(x["raw"][hi]), delta=1e-3)
                got, raw = needs(specs["s0"], time.time())
                for (_, hi, _), mg in zip(CAL_OUTPUTS, margin):
                    self.assertAlmostEqual(got[hi], max(raw[hi - 1], math.expm1(math.log1p(raw[hi]) + mg)), places=9)
                # a restarted dispatcher reads the window back from the shadow log at its first use
                cfg.queues["testq"] = self.disp.qcfg
                again = Dispatcher(LocalStore(cfg), cfg, queue_name="testq")
                pred = again._predictor_switch.predictor(History([]), time.time())
                toks = tuple(normalize_cmd_tokens(specs["s0"]["cmd"]))
                self.assertEqual(astuple(pred.need([ShardQuery(specs["s0"], toks, 0.0)], machine)[0]), got)
                self.assertEqual(len(again._predictor_switch.calibrator), CAL_MIN_RUNS + 10 + 2)
            finally:
                w.close()

    def test_workload_reservation_events_are_opt_in_and_keep_start_bounds(self) -> None:
        for enabled in (False, True):
            with self.subTest(enabled=enabled), tempfile.TemporaryDirectory() as td:
                self.calibration_window(td, time.time())
                shards = [
                    {"id": sid, "after": after, "cmd": [sys.executable, "-c", "pass"],
                     "profile": "example", "workload": {"version": 1, "items": ["example/a", "example/b"]}}
                    for sid, after in (("first", []), ("repeat", ["first"]), ("later", ["repeat"]))
                ]
                home, _, _, _ = self.run_two(td, shadow=False, weights=True, predictor="model",
                                             shards=shards, workload_shadow=enabled)
                cfg = load_config(home=home, allow_unsafe_fs=True)
                events = [json.loads(x) for x in (cfg.logs_dir / "queue-testq.jsonl").read_text().splitlines()]
                starts = [e for e in events if e["ev"] == "start"]
                comparisons = [e for e in events if e["ev"] == "workload_reservation_shadow"]
                self.assertEqual([e["shard"] for e in starts], ["first", "repeat", "later"])
                self.assertTrue(all(e["est"]["src"] == "model" for e in starts))
                self.assertTrue(all("workload_reservation_shadow" not in e for e in starts))
                rows = LocalStore(cfg).load_shard_history(queue_name="testq")
                self.assertEqual(len(rows), 3)
                self.assertEqual({row["key_workload"] for row in rows}, {starts[0]["key_workload"]})
                if enabled:
                    ends = [e for e in events if e["ev"] == "end"]
                    expected = [sum(end["t"] < start["t"] for end in ends) for start in starts]
                    self.assertGreater(expected[-1], 0)
                    self.assertEqual([e["retained_rows"] for e in comparisons], expected)
                    for start, event in zip(starts, comparisons):
                        self.assertEqual((start["job"], start["shard"], start["attempt"], start["key_workload"]),
                                         (event["job"], event["shard"], event["attempt"], event["key_workload"]))
                        self.assertEqual(event["status"], "compared")
                        self.assertEqual(event["actual_bound_gib"], start["est"]["bound"])
                        self.assertEqual(event["legacy_bound_gib"], start["est"]["bound"])
                else:
                    self.assertIsNone(self.disp._workload_reservation_shadow)
                    self.assertEqual(comparisons, [])

    def test_workload_rotation_does_not_reorder_dispatch_or_start_events(self) -> None:
        from dasteam.queue import dispatcher
        from dasteam.queue.workload_shadow import WorkloadShadowTick
        from test_worker import _fake_metrics

        plan, compare_plan, compare = dispatcher.plan, WorkloadShadowTick.compare_plan, WorkloadShadowTick.compare
        planned, compared = [], []

        def record_plan(*args, **kwargs):
            result = plan(*args, **kwargs)
            planned.extend(c.shard_id for c in result.starts)
            return result

        def rotate(tick, starts):
            for i, candidate in enumerate(starts):
                tick.shadow.selection_age[candidate.spec["key_workload"]] = -i
            return compare_plan(tick, starts)

        def record_comparison(tick, candidate):
            compared.append(candidate.shard_id)
            return compare(tick, candidate)

        with tempfile.TemporaryDirectory() as td:
            self.calibration_window(td, time.time())
            shards = [
                {"id": f"case{i}", "after": [], "cmd": [sys.executable, "-c", "pass"], "profile": "example",
                 "workload": {"version": 1, "items": [f"example/{i}"]}}
                for i in range(3)
            ]
            with mock.patch.object(HostSampler, "sample", return_value=_fake_metrics()), \
                    mock.patch.object(dispatcher, "plan", side_effect=record_plan), \
                    mock.patch.object(WorkloadShadowTick, "compare_plan", new=rotate), \
                    mock.patch.object(WorkloadShadowTick, "compare", new=record_comparison):
                home, _, _, _ = self.run_two(td, shadow=False, weights=True, predictor="model",
                                             shards=shards, workload_shadow=True)
            events = [json.loads(line) for line in (home / "logs" / "queue-testq.jsonl").read_text().splitlines()]
            self.assertEqual(len(planned), len(shards))
            self.assertEqual(compared, list(reversed(planned)))
            self.assertEqual([e["shard"] for e in events if e["ev"] == "start"], planned)
            self.assertEqual([e["shard"] for e in events if e["ev"] == "workload_reservation_shadow"], planned)

    def test_workload_shadow_errors_do_not_interrupt_production(self) -> None:
        from dasteam.queue.eventlog import QueueEventLog
        from dasteam.queue.workload_shadow import WorkloadReservationShadow, WorkloadShadowTick

        original_event = QueueEventLog.event

        def fail_shadow_event(log, event, now, **fields):
            if event == "workload_reservation_shadow":
                raise RuntimeError("injected log failure")
            return original_event(log, event, now, **fields)

        failures = (
            ("setup", mock.patch("dasteam.queue.dispatcher.WorkloadReservationShadow",
                                 side_effect=RuntimeError("injected setup failure"))),
            ("observation", mock.patch.object(WorkloadReservationShadow, "observe",
                                               side_effect=RuntimeError("injected observation failure"))),
            ("tick", mock.patch.object(WorkloadReservationShadow, "tick",
                                       side_effect=RuntimeError("injected tick failure"))),
            ("comparison", mock.patch.object(WorkloadShadowTick, "compare",
                                             side_effect=RuntimeError("injected comparison failure"))),
            ("event", mock.patch.object(QueueEventLog, "event", new=fail_shadow_event)),
        )
        for stage, failure in failures:
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as td:
                self.calibration_window(td, time.time())
                shards = [
                    {"id": sid, "after": after, "cmd": [sys.executable, "-c", "pass"],
                     "profile": "example", "workload": {"version": 1, "items": ["example/a"]}}
                    for sid, after in (("first", []), ("next", ["first"]))
                ]
                # Constructing the dispatcher itself logs outside run_two's tick redirect.
                outside = io.StringIO()
                with failure, contextlib.redirect_stderr(outside):
                    home, _, manifest, err = self.run_two(
                        td, shadow=False, weights=True, predictor="model", shards=shards, workload_shadow=True,
                    )
                cfg = load_config(home=home, allow_unsafe_fs=True)
                store = LocalStore(cfg)
                job = store.get_job("job-shadow")
                self.assertEqual(job["state"], "done")
                self.assertEqual([(shard["state"], shard["attempts"]) for shard in job["shards"]],
                                 [("done", 1), ("done", 1)])
                history = store.load_shard_history(queue_name="testq")
                self.assertEqual([row["key_exact"] for row in history], [shard["key_exact"] for shard in manifest["shards"]])
                path = cfg.logs_dir / "queue-testq.jsonl"
                events = [json.loads(line) for line in path.read_text().splitlines()]
                transitions = [(e["ev"], e["shard"], e["attempt"]) for e in events
                               if e["ev"] in {"start", "end"}]
                self.assertEqual(transitions, [("start", "first", 1), ("end", "first", 1),
                                               ("start", "next", 1), ("end", "next", 1)])
                self.assertIsNone(self.disp._workload_reservation_shadow)
                self.assertEqual((outside.getvalue() + err).count("workload reservation shadow disabled"), 1)

    def test_the_model_predictor_without_calibration_data_is_the_raw_model(self) -> None:
        # real ticks with predictor = model, the shadow off: no run is scored, no margins, no failure
        with tempfile.TemporaryDirectory() as td:
            home, lines, m, err = self.run_two(td, shadow=False, weights=True, predictor="model")
            self.assertEqual(lines, [])
            self.assertNotIn("failed", err)
            switch = self.disp._predictor_switch
            self.assertEqual(len(switch.calibrator), 0)
            pred = switch.predictor(History([]), time.time())
            self.assertIsInstance(pred, ModelPredictor)
            spec = m["shards"][0]
            toks = tuple(normalize_cmd_tokens(spec["cmd"]))
            machine = COORDINATOR
            w = ModelWeights(weights_path(home, "testq"))
            try:
                self.assertEqual(astuple(pred.need([ShardQuery(spec, toks, 5.0)], machine)[0]),
                                 w.predict([(toks, None, 5.0, default_estimate(History([]), spec), None)], machine)[0])
            finally:
                w.close()

    def test_nothing_is_logged_without_weights_or_with_the_switch_off(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            _, lines, _, err = self.run_two(td, shadow=True, weights=False)
            self.assertEqual(lines, [])
            self.assertEqual(err.count("shadow predictions not logged (weights absent"), 1)
        with tempfile.TemporaryDirectory() as td:
            _, lines, _, err = self.run_two(td, shadow=False, weights=True)
            self.assertEqual(lines, [])
            self.assertNotIn("shadow", err)


NOW = 2_000_000.0


def shadow_line(log: QueueShadowLog, t: float, machine: str, actual: list[float], model: list[float],
                default: list[float], state: str = "done") -> None:
    log.line(t, job="j", shard="s", attempt=1, machine=machine, state=state, steps=5, actual=actual, model=model,
             default=default)


class TestAccuracy(unittest.TestCase):
    """The model's accuracy from a synthetic shadow log: actual [mem mean, peak, cpu, wall];
    predictions [mem, mem hi, cpu, cpu hi, rem, rem hi, peak, peak hi]."""

    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.home = Path(self._td.name)
        self.logs = self.home / "logs"
        self.log = QueueShadowLog(self.logs, "qm")
        m = [2.0, 4.0, 1.0, 2.0, 100.0, 200.0, 4.0, 5.0]
        d = [1.0, 3.0, 2.0, 2.0, 50.0, 50.0, 3.0, 3.0]
        # last hour, allegro: errors of the model's peak 0.5, 1, 2 -> median 1; the default's 0.5, 2, 3 -> 2
        shadow_line(self.log, NOW - 60, "allegro", [2.0, 3.5, 1.0, 100.0], m, d)
        shadow_line(self.log, NOW - 120, "allegro", [1.0, 5.0, 1.5, 150.0], m, d)
        shadow_line(self.log, NOW - 180, "allegro", [5.0, 6.0, 3.0, 250.0], m, d)
        shadow_line(self.log, NOW - 200, "allegro", [9.0, 9.0, 9.0, 9.0], m, d, state="cancelled")  # not scored
        shadow_line(self.log, NOW - 210, "allegro", [9.0, 9.0, 9.0, 9.0], m[:6], d[:6])  # before the peak: not scored
        shadow_line(self.log, NOW - 7200, "moderato", [2.0, 2.0, 1.0, 100.0], m, d)  # the day only
        shadow_line(self.log, NOW - 2 * 86400, "moderato", [2.0, 2.0, 1.0, 100.0], m, d)  # older than a day

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_errors_and_coverage_per_window_and_machine(self) -> None:
        acc = ShadowScore(self.log.path).summary(NOW)
        self.assertEqual(list(acc["hour"]), ["all", "allegro"])
        self.assertEqual(list(acc["day"]), ["all", "allegro", "moderato"])
        hour = acc["hour"]["all"]
        self.assertEqual(hour["n"], 3)
        self.assertEqual(hour["model"]["peak"], {"median": 1.0, "mean": 1.1667, "cov": 0.6667})  # peaks 3.5, 5, 6 vs 4|5
        self.assertEqual(hour["default"]["peak"], {"median": 2.0, "mean": 1.8333, "cov": 0.0})
        self.assertEqual(hour["model"]["cpu"], {"median": 0.5, "mean": 0.8333, "cov": 0.6667})
        self.assertEqual(hour["default"]["cpu"], {"median": 1.0, "mean": 0.8333, "cov": 0.6667})
        self.assertEqual(hour["model"]["rem"], {"median": 50.0, "mean": 66.6667, "cov": 0.6667})
        self.assertEqual(hour["default"]["rem"], {"median": 100.0, "mean": 116.6667, "cov": 0.0})
        self.assertEqual(acc["day"]["all"]["n"], 4)
        self.assertEqual(acc["day"]["moderato"]["model"]["peak"], {"median": 2.0, "mean": 2.0, "cov": 1.0})
        lines = accuracy_lines(acc)
        self.assertEqual(lines[0], "all: hour 3 runs: peak 1.00|2.00G ≤hi 67|0% · cpu 0.50|1.00c ≤hi 67|67% · "
                                   "left 50|100s ≤hi 67|0%; day 4 runs: peak 1.50|1.50G ≤hi 75|25% · "
                                   "cpu 0.25|1.00c ≤hi 75|75% · left 25|75s ≤hi 75|0%")
        self.assertTrue(lines[2].startswith("moderato: day 1 runs: peak 2.00|1.00G"))

    def test_reads_only_what_was_appended_through_a_rotation(self) -> None:
        score = ShadowScore(self.log.path)
        self.assertEqual(score.summary(NOW)["hour"]["all"]["n"], 3)
        m = [1.0] * 8
        shadow_line(self.log, NOW - 10, "allegro", [1.0, 1.0, 1.0, 1.0], m, m)
        self.assertEqual(score.summary(NOW + 1)["hour"]["all"]["n"], 3)  # recomputed at most once a minute
        self.assertEqual(score.summary(NOW + 1, max_age_s=0)["hour"]["all"]["n"], 4)
        shadow_line(self.log, NOW - 5, "allegro", [1.0, 1.0, 1.0, 1.0], m, m)
        os.replace(self.log.path, self.log.path.with_name(self.log.path.name + ".1"))  # as a rotation does
        shadow_line(self.log, NOW - 1, "allegro", [1.0, 1.0, 1.0, 1.0], m, m)
        self.assertEqual(score.summary(NOW + 2, max_age_s=0)["hour"]["all"]["n"], 6)
        self.assertEqual(ShadowScore(self.log.path).summary(NOW + 2)["hour"]["all"]["n"], 6)  # a fresh reader agrees
        later = score.summary(NOW + 3661)  # the windows move on without new lines
        self.assertEqual((later["hour"], later["day"]["all"]["n"]), ({}, 7))

    def test_hourly_coverage_and_the_time_the_weights_went_live(self) -> None:
        score = ShadowScore(self.log.path)
        score.summary(NOW, born=NOW - 7300)
        hours = score.hourly()
        self.assertEqual(len(hours), 24)
        self.assertEqual(hours[-1]["t"], NOW - NOW % 3600)  # the current clock hour last
        self.assertEqual(sum(h["n"] for h in hours), 4)  # the cancelled and the pre-peak lines not scored
        # NOW is 2000 s into its hour: the last hour's three runs are in the current one, moderato's two hours back
        self.assertEqual((hours[-1]["n"], hours[-1]["model"], hours[-1]["default"]),
                         (3, [0.6667, 0.6667, 0.6667], [0.0, 0.6667, 0.0]))
        self.assertEqual((hours[-3]["n"], hours[-3]["model"], hours[-3]["default"]), (1, [1.0, 1.0, 1.0], [1.0, 1.0, 0.0]))
        self.assertEqual((hours[-2]["n"], hours[-2]["model"], hours[0]["default"]), (0, None, None))
        self.assertEqual(score.live_since(), NOW - 7200)  # the first scored run at or after the weights' birth
        score.summary(NOW, born=NOW - 150)  # new weights: recomputed at once
        self.assertEqual(score.live_since(), NOW - 120)
        score.summary(NOW, born=NOW - 3 * 86400)  # older than the runs held: not known
        self.assertIsNone(score.live_since())

    def test_shown_by_queue_predictor_the_dashboard_and_top(self) -> None:
        (self.home / "config.toml").write_text('timezone = "UTC"\n[queues.qm]\npredictor_shadow = true\n')
        st = TrainStatus(exclude={"moderato": NOW - 86400.0})
        st.learned("allegro", NOW - 3 * 3600, 0.5, NOW - 3600)
        st.learned("moderato", NOW - 2 * 3600, 0.25, NOW - 60)
        st.saved(1467, NOW - 8, 0.25)
        st.born = NOW - 7300
        st.write(status_path(self.home, "qm"), NOW - 8)
        out = io.StringIO()
        with mock.patch("dasteam.queue.cli.now_ts", return_value=NOW), contextlib.redirect_stdout(out):
            self.assertEqual(queue_cli.run_cli(["--home", str(self.home), "--queue", "qm", "predictor", "--details"]), 0)
        text = out.getvalue().splitlines()
        self.assertEqual(text[0], "queue qm: predictor default")
        self.assertTrue(text[1].startswith("  Model: SHADOWING. The model predicts every job; the default estimator "
                                           "still decides. Live since "), text[1])
        self.assertIn("  Last hour, 3 runs scored.", text[2])
        self.assertTrue(text[6].strip().startswith("Peak memory     1.00 GiB     2.00 GiB     67% too low         0% too low"),
                        text[6])
        self.assertIn("Training: Trained on 2 runs from ", "\n".join(text))
        self.assertIn("Runs per machine: allegro 1, moderato 1", [x.strip() for x in text])
        details = text.index(next(x for x in text if x.startswith("  details: model (machine-generic; weights absent")))
        self.assertTrue(text[details + 1].strip().startswith("all: hour 3 runs: peak 1.00|2.00G"))

        cfg = load_config(home=self.home, allow_unsafe_fs=True)
        store = LocalStore(cfg)
        try:
            store.set_queue_meta("qm", "last_tick", {"t": NOW, "model": {"predictor": "default", "setting": "default",
                                                                          "per_machine": False, "shadow": True,
                                                                          "steps": 1467, "written_at": NOW - 180}})
            with mock.patch("dasteam.tui.snapshot.now_ts", return_value=NOW):
                snap = collect(store, cfg, HostSampler(), queue_name="qm")
        finally:
            store.close()
        model = snap["queue"]["model"]
        self.assertEqual((model["steps"], model["accuracy"]["hour"]["all"]["n"]), (1467, 3))
        # the snapshot's new fields: the trainer's status, the hourly coverage, the panel
        self.assertEqual((model["training"]["runs"], model["training"]["by_machine"], model["training"]["steps"]),
                         (2, {"allegro": 1, "moderato": 1}, 1467))
        self.assertEqual((len(model["hourly"]), sum(h["n"] for h in model["hourly"])), (24, 4))
        p = model["panel"]
        self.assertEqual((p["state"], p["since"], p["chip"]["text"]),
                         ("shadowing", NOW - 7200, "Model · peak 67% · CPU 67% · time 67%"))
        self.assertEqual(p["training"]["by_machine"], {"allegro": 1, "moderato": 1})
        self.assertEqual(json.loads(json.dumps(snap))["queue"]["model"]["panel"], p)  # plain data
        self.assertEqual(top._model_text(model, NOW, 200),
                         "  Model · shadowing · peak 67% · CPU 67% · time 67% within the high estimate (target 90%) · "
                         "3 runs scored")
        self.assertIsNone(top._model_text({**model, "panel": {**p, "chip": None}}, NOW, 200))


if __name__ == "__main__":
    unittest.main()
