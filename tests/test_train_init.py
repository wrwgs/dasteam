# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`queue train-init` (skipped without PyTorch): the first training on a queue's logs, read-only,
with the runs it may learn from, the loss over time in the trainer's log, and the weights."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import math
import random
import tempfile
import unittest
import warnings
from pathlib import Path

from dasteam.machine_names import MachineNames
from dasteam.config import QueueConfig
from dasteam.queue.eventlog import QueueEventLog, QueueSeriesLog, QueueTrainLog
from dasteam.queue.model_weights import HEADER_SIZE, UNBOUNDED, Dims, ModelWeights
from dasteam.queue.predictor import weights_path
from dasteam.queue.rundata import log_files, records_from_logs
from dasteam.queue.runrecord import RunRecord
from dasteam.queue.runstore import runs_path
from dasteam.queue.workload_model import model_tokens
from old_weights import rewrite_as
from dasteam.queue.train_status import read_status, status_path

ALLEGRO = MachineNames(coordinators={"qm": "allegro"})  # the queue's runs without a worker ran on allegro

HAVE_TORCH = importlib.util.find_spec("torch") is not None
if HAVE_TORCH:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # a CPU build without NumPy warns on import
        import torch  # noqa: F401
    from dasteam.queue.cli import run_cli
    from dasteam.train.init import run_train_init, run_train_range, train_init
    from dasteam.train.model import Trainer, decay_weight
    from dasteam.train.serve import TrainerLock, lock_path

BOUND = 5000.0  # moderato's runs started before this are excluded


def write_logs(logs: Path) -> None:
    """Series lines of 6 allegro runs before the event log starts (t 100-700); then the event log
    from t 1000: 40 allegro runs, 10 moderato runs before BOUND and 10 after, one cancelled run."""
    rng = random.Random(5)
    events = QueueEventLog(logs, "qm")
    series = QueueSeriesLog(logs, "qm")

    def run(i: int, start: float, worker: str | None, *, logged: bool, state: str = "done") -> None:
        kind = ("cargo", "build", f"p{i % 3}") if i % 2 else ("cargo", "test", f"p{i % 3}")
        wall = 40.0 if i % 2 else 10.0
        if logged:
            events.event("start", start, job="j", shard=f"s{i}", attempt=1, worker=worker, tokens=list(kind),
                         typical_gib=3.0, bound_gib=6.5, need_cores=3.0, expected_s=25.0)
            events.event("end", start + wall, job="j", shard=f"s{i}", worker=worker)
        n = int(wall // 2)
        level = 6.0 if i % 2 else 1.0
        series.run(start + wall, job="j", shard=f"s{i}", attempt=1, worker=worker, key_exact="p|" + " ".join(kind),
                   key_family="p|cargo", wall_s=wall, exit=0, state=state, started_at=start, tokens=list(kind),
                   series={"interval_s": 2.0, "mem_gib": [level * rng.uniform(0.9, 1.1) for _ in range(n)],
                           "cpu_cores": [level * rng.uniform(0.8, 1.0) for _ in range(n)]})

    for i in range(6):
        run(i, 100.0 + 100 * i, None, logged=False)
    events.event("tick", 1000.0, running=0)
    t = 1000.0
    for i in range(40):
        t += 50.0
        run(100 + i, t, None, logged=True)
    for i in range(10):
        run(200 + i, BOUND - 1000.0 + 50 * i, "moderato", logged=True)
        run(300 + i, BOUND + 50 * i, "moderato", logged=True)
    run(400, t + 100.0, None, logged=True, state="cancelled")


@unittest.skipUnless(HAVE_TORCH, "PyTorch is not installed (extra dasteam[train])")
class TestTrainInit(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.home = Path(self._td.name)
        self.logs = self.home / "logs"
        write_logs(self.logs)
        self.qcfg = QueueConfig(name="qm", train_exclude={"moderato": BOUND})

    def tearDown(self) -> None:
        self._td.cleanup()

    def init(self, **kw: object) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run_train_init(self.home, self.logs, "qm", ALLEGRO, self.qcfg, epochs=4, batch=4, shuffle=8, lr=3e-3,
                                **kw)  # type: ignore[arg-type]
        return rc, err.getvalue()

    def test_learns_from_the_runs_the_event_log_covers_and_writes_the_weights(self) -> None:
        rc, err = self.init()
        self.assertEqual(rc, 0, err)
        self.assertIn("allegro: 40 used, 6 before the event log, 0 excluded, 1 cancelled or without series", err)
        self.assertIn("moderato: 10 used, 0 before the event log, 10 excluded, 0 cancelled or without series", err)
        w = ModelWeights(weights_path(self.home, "qm"))
        try:
            self.assertFalse(w.dims.per_machine)
            self.assertEqual(w.steps, 4 * 13)  # 50 runs a pass in batches of 4
        finally:
            w.close()
        lines = [json.loads(x) for x in (self.logs / "queue-qm-train.jsonl").read_text().splitlines()]
        losses = [x["loss"] for x in lines if "loss" in x]
        self.assertEqual([x["epoch"] for x in lines if "loss" in x], [1, 2, 3, 4])
        self.assertLess(losses[-1], losses[0])
        self.assertEqual((lines[0]["event"], lines[-1]["event"], lines[-1]["used"]),
                         ("start", "end", {"allegro": 40, "moderato": 10}))
        self.assertFalse(runs_path(self.home, "qm").exists())  # the run-data file is the dispatcher's
        st = read_status(status_path(self.home, "qm"))  # what the weights learned from, for the Model card
        assert st is not None
        self.assertEqual((st["runs"], st["by_machine"], st["excluded"], st["exclude"], st["steps"]),
                         (50, {"allegro": 40, "moderato": 10}, {"moderato": 10}, {"moderato": BOUND}, 4 * 13))
        self.assertEqual((st["first_start"], st["last_start"], st["loss"]), (1050.0, BOUND + 450.0, losses[-1]))
        self.assertEqual(st["born"], st["last_step_at"])

    def test_runs_before_the_event_log_on_request(self) -> None:
        rc, err = self.init(include_unmatched=True)
        self.assertEqual(rc, 0, err)
        # they pass the event-log bound, but without a start event they have no default's estimate
        self.assertIn("allegro: 40 used, 0 before the event log, 0 excluded, 1 cancelled or without series, "
                      "6 without the default's estimate", err)

    def test_refused_while_a_trainer_runs(self) -> None:
        with TrainerLock(lock_path(self.home, "qm")):
            rc, err = self.init()
        self.assertEqual(rc, 1)
        self.assertIn("another trainer holds", err)
        self.assertFalse(weights_path(self.home, "qm").exists())

    def test_cli(self) -> None:
        (self.home / "config.toml").write_text(
            '[queues.qm]\ntrain_exclude = { moderato = "before 1970-01-01T01:23:20+00:00" }\n[queue]\nlocal_name = "allegro"\n')
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run_cli(["--home", str(self.home), "--queue", "qm", "train-init", "--epochs", "1", "--batch", "8"])
        self.assertEqual(rc, 0, err.getvalue())
        self.assertIn("moderato: 10 used, 0 before the event log, 10 excluded", err.getvalue())
        self.assertTrue(weights_path(self.home, "qm").exists())

    def range_(self) -> tuple[int, str]:
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run_train_range(self.home, self.logs, "qm", ALLEGRO, self.qcfg)
        return rc, err.getvalue()

    def test_train_range_gives_version_8_weights_their_range_and_changes_nothing_else(self) -> None:
        rc, err = self.init()
        self.assertEqual(rc, 0, err)
        trained = ModelWeights(weights_path(self.home, "qm"))
        want = trained.limits  # what train-init recorded over the runs it learned from
        trained.close()
        path = weights_path(self.home, "qm")
        kept = rewrite_as(path, 8)  # the live weights: version 8, no range
        old = path.read_bytes()
        w = ModelWeights(path)
        self.assertEqual((w.version, w.limits), (8, None))
        steps, written, rows = w.steps, w.written_at, dict(w.machine_rows)
        w.close()
        rc, err = self.range_()
        self.assertEqual(rc, 0, err)
        self.assertIn("allegro: 40 used", err)
        self.assertIn("moderato: 10 used", err)
        self.assertIn("version 9 with the range of 50 runs", err)
        new = path.read_bytes()
        w = ModelWeights(path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.steps, w.written_at, dict(w.machine_rows)), (9, steps, written, rows))
        self.assertEqual(w.params(), kept)  # the parameters, equal
        n = 4 * w.dims.param_count  # and byte for byte
        self.assertEqual(new[HEADER_SIZE:HEADER_SIZE + n], old[HEADER_SIZE:HEADER_SIZE + n])
        self.assertEqual(new[HEADER_SIZE + n + 32:], old[HEADER_SIZE + n:])  # the machine names
        self.assertTrue(w.limits is not None and all(math.isfinite(m) and m > 0 for m in w.limits))
        self.assertEqual(w.limits, want)  # the range of the same runs, as train-init takes it
        self.assertEqual(w.limits[0::2], w.limits[1::2])
        # a trainer resumed from it keeps the range, which a version 8 file would not give it
        trainer = Trainer(path, exclude=self.qcfg.train_exclude)
        self.assertEqual(trainer.limits, list(w.limits))
        # taking it again from the same logs changes nothing
        rc, _ = self.range_()
        self.assertEqual((rc, path.read_bytes()), (0, new))

    def test_train_range_refuses_what_it_cannot_do(self) -> None:
        rc, err = self.range_()  # no weights
        self.assertEqual(rc, 1)
        self.assertIn("no weights", err)
        rc, err = self.init()
        path = weights_path(self.home, "qm")
        before = path.read_bytes()
        with TrainerLock(lock_path(self.home, "qm")):
            rc, err = self.range_()
        self.assertEqual(rc, 1)
        self.assertIn("another trainer holds", err)
        rewrite_as(path, 7)  # not a version 9 file's parameters
        old = path.read_bytes()
        rc, err = self.range_()
        self.assertEqual(rc, 1)
        self.assertIn("not changed", err)
        self.assertEqual(path.read_bytes(), old)
        path.write_bytes(b"not weights" * 20)
        rc, err = self.range_()
        self.assertEqual(rc, 1)
        self.assertIn("not changed", err)
        self.assertNotEqual(before, old)
        path.unlink()
        empty = Path(self._td.name) / "empty"
        rc = run_train_range(empty, empty / "logs", "qm", ALLEGRO, self.qcfg)  # no weights, no logs
        self.assertEqual(rc, 1)

    def test_cli_train_range(self) -> None:
        (self.home / "config.toml").write_text('[queue]\nlocal_name = "allegro"\n')
        self.init()
        rewrite_as(weights_path(self.home, "qm"), 8)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            rc = run_cli(["--home", str(self.home), "--queue", "qm", "train-range"])
        self.assertEqual(rc, 0, err.getvalue())
        w = ModelWeights(weights_path(self.home, "qm"))
        self.addCleanup(w.close)
        self.assertEqual(w.version, 9)
        self.assertNotEqual(w.limits, UNBOUNDED)

    def test_a_tagged_run_trains_the_one_model_from_the_logs(self) -> None:
        spec = {"profile": "example|route", "key_workload": "workload:v1:new", "key_exact": "profile:example|route|x",
                "key_family": "profile:example|route",
                "workload": {"version": 1, "items": ["example/a"], "quantities": {"size": 13}}}
        fields = dict(job="tagged", shard="s", attempt=1, worker="allegro",
                      **{k: spec[k] for k in ("key_workload", "workload", "key_exact", "key_family")})
        QueueEventLog(self.logs, "qm").event("start", 20000, **fields, tokens=["x"], typical_gib=2, bound_gib=3,
                                             need_cores=1, expected_s=4)
        QueueSeriesLog(self.logs, "qm").run(
            20004, **fields, tokens=["x"], wall_s=4, exit=0, started_at=20000,
            series={"interval_s": 2, "mem_gib": [1, 2], "cpu_cores": [1, 1]},
        )
        stats: dict[str, float] = {}
        [tagged] = [r for r in records_from_logs(log_files(self.logs / "queue-qm.jsonl", self.logs / "archive"),
                                                 log_files(self.logs / "queue-qm-series.jsonl", self.logs / "archive"),
                                                 ALLEGRO, "qm", stats) if r.start == 20000]
        self.assertEqual(tagged.tokens, tuple(model_tokens(spec)))
        self.assertEqual(tagged.profile, "example|route")
        rc, err = self.init()
        self.assertEqual(rc, 0, err)
        self.assertTrue(weights_path(self.home, "qm").exists())
        self.assertFalse((self.home / "workload-v2-roll").exists())
        self.assertFalse((self.logs / "workload-v2-roll").exists())

    def test_the_logs_give_the_newest_start_before_the_first_record(self) -> None:
        stats: dict[str, float] = {}
        records = records_from_logs(log_files(self.logs / "queue-qm.jsonl", self.logs / "archive"),
                                    log_files(self.logs / "queue-qm-series.jsonl", self.logs / "archive"),
                                    ALLEGRO, "qm", stats)
        next(records)
        self.assertEqual(stats["newest_start"], BOUND + 450.0)  # the last moderato run's

    def test_old_runs_fade_by_their_half_life(self) -> None:
        self.assertEqual(decay_weight(0.0, 6.0), 1.0)
        self.assertEqual(decay_weight(-5.0, 6.0), 1.0)
        self.assertAlmostEqual(decay_weight(6 * 3600.0, 6.0), 0.5)
        self.assertAlmostEqual(decay_weight(18 * 3600.0, 6.0), 0.125)
        self.assertEqual(decay_weight(1e9, 0.0), 1.0)  # half-life 0: no fading
        # The same command took 100 s five days ago and takes 10 s now, as many runs of each: with a
        # half-life of 6 h the old runs weigh 2^-20 and the high quantile of the remaining time
        # at the start is the new runs'; without fading it is the old runs'.
        newest = 1_000_000.0
        tokens = ("cargo", "test", "-p", "x")
        rng = random.Random(7)

        def run(old: bool) -> RunRecord:
            wall = (100.0 if old else 10.0) * rng.uniform(0.95, 1.05)
            start = newest - (5 * 86400.0 if old else rng.uniform(0.0, 3600.0))
            n = int(wall // 2)
            return RunRecord(tokens, "p|x", "allegro", start, wall, "done", 0, 2.0, (1.0,) * n, (1.0,) * n, (),
                             default=(1.0, 1.0, 1.0, 30.0))

        runs = [run(i % 2 == 0) for i in range(200)]

        def records(stats: dict[str, float]):  # type: ignore[no-untyped-def]
            stats["newest_start"] = newest
            return iter(runs)

        def high_remaining(half_life_h: float) -> float:
            trainer = Trainer(self.home / f"w{half_life_h}.bin", Dims(), lr=3e-3, seed=0)
            train_init(trainer, records, 0.0, QueueTrainLog(self.logs, "qm"), epochs=8, batch=4, shuffle=16,
                       half_life_h=half_life_h)
            with torch.no_grad():
                return float(torch.expm1(trainer.model.forward_set([(tokens, None, 0.0, (1.0, 1.0, 1.0, 30.0), None)], "allegro")[0][5]))

        self.assertLess(high_remaining(6.0), 30.0)
        self.assertGreater(high_remaining(0.0), 60.0)
        line = json.loads((self.logs / "queue-qm-train.jsonl").read_text().splitlines()[0])
        self.assertEqual((line["event"], line["half_life_h"]), ("start", 6.0))


if __name__ == "__main__":
    unittest.main()
