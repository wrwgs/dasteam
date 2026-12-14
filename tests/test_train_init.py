"""`queue train-init` (skipped without PyTorch): the first training on a queue's logs, read-only,
with the runs it may learn from, the loss over time in the trainer's log, and the weights."""

from __future__ import annotations

import contextlib
import importlib.util
import io
import json
import random
import tempfile
import unittest
import warnings
from pathlib import Path

from dasteam.config import QueueConfig
from dasteam.queue.eventlog import QueueEventLog, QueueSeriesLog
from dasteam.queue.model_weights import ModelWeights
from dasteam.queue.predictor import weights_path
from dasteam.queue.runstore import runs_path
from dasteam.queue.train_status import read_status, status_path

HAVE_TORCH = importlib.util.find_spec("torch") is not None
if HAVE_TORCH:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # a CPU build without NumPy warns on import
        import torch  # noqa: F401
    from dasteam.queue.cli import run_cli
    from dasteam.train.init import run_train_init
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
            events.event("start", start, job="j", shard=f"s{i}", attempt=1, worker=worker, tokens=list(kind))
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
            rc = run_train_init(self.home, self.logs, "qm", "allegro", self.qcfg, epochs=4, batch=4, shuffle=8, lr=3e-3,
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
        self.assertIn("allegro: 46 used, 0 before the event log", err)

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


if __name__ == "__main__":
    unittest.main()
