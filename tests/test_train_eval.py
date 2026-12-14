"""`queue train-eval` (skipped without PyTorch): a training setting scored on the most recent runs
of a queue's history, the model following the history as train-serve does."""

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
from dasteam.queue.model_weights import Dims
from dasteam.queue.predictor import weights_path
from dasteam.queue.runrecord import RunRecord
from dasteam.queue.runstore import runs_path

HAVE_TORCH = importlib.util.find_spec("torch") is not None
if HAVE_TORCH:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # a CPU build without NumPy warns on import
        import torch  # noqa: F401
    from dasteam.queue.cli import run_cli
    from dasteam.train.holdout import evaluate, summary
    from dasteam.train.model import Trainer

    from test_train_init import write_logs

A = ("cargo", "test", "-p", "a")
B = ("lake", "build", "B")


def _run(tokens: tuple[str, ...], start: float, wall: float, mem: float) -> RunRecord:
    n = max(1, int(wall // 2))
    return RunRecord(tokens, "p|" + " ".join(tokens), "allegro" if int(start) % 2 else "moderato", start, wall,
                     "done", 0, 2.0, (mem,) * n, (1.0,) * n, (), peak_gib=mem)


@unittest.skipUnless(HAVE_TORCH, "PyTorch is not installed (extra dasteam[train])")
class TestTrainEval(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.home = Path(self._td.name)

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_held_out_runs_are_scored_at_their_start_and_new_commands_by_runs_seen(self) -> None:
        rng = random.Random(4)
        # 80 runs of A, then 20 held out: 10 of A and 10 of B, a command no earlier run had; one
        # run starts every 100 s and takes 10 s (A) or 20 s (B), so each B run follows the last
        # one's end by more than a poll
        runs = [_run(A, 100.0 * i + rng.random(), 10.0, 1.0) for i in range(80)]
        runs += [_run(A if i % 2 else B, 8000.0 + 100.0 * i + rng.random(), 10.0 if i % 2 else 20.0, 1.0 if i % 2
                      else 4.0) for i in range(20)]
        work = self.home / "w"
        work.mkdir()
        trainer = Trainer(work / "weights.bin", Dims(), lr=3e-3, seed=0)
        rows = evaluate(runs, trainer, work, half_life_h=6.0, replay=4, epochs=2, batch=8, shuffle=16)
        s = summary(rows)
        self.assertEqual(s["all"]["n"], 20)
        self.assertEqual(sum(x["n"] for x in s["machines"].values()), 20)
        self.assertEqual(sorted(r.wall_s for r in rows), [10.0] * 10 + [20.0] * 10)
        self.assertTrue(all(r.rem <= r.rem_hi and r.peak <= r.peak_hi for r in rows))
        # new commands by how many of their runs the model learned from online before their start
        self.assertEqual(s["new_commands"]["n"], 10)  # B's runs; A was known at train-init
        self.assertEqual([s["new_by_seen"][k]["n"] for k in ("0", "1", "2-4", "5-16", "17+")], [1, 1, 3, 5, 0])
        self.assertEqual([r.seen for r in rows if r.seen is not None], list(range(10)))
        self.assertFalse(runs_path(self.home, "qm").exists())

    def test_cli_reads_the_logs_and_writes_nothing_of_the_queue(self) -> None:
        logs = self.home / "logs"
        write_logs(logs)
        (self.home / "config.toml").write_text(
            '[queues.qm]\ntrain_exclude = { moderato = "before 1970-01-01T01:23:20+00:00" }\n'
            'train_half_life_h = 6\n[queue]\nlocal_name = "allegro"\n')
        out, err = io.StringIO(), io.StringIO()
        before = sorted(p.name for p in logs.iterdir())
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = run_cli(["--home", str(self.home), "--queue", "qm", "train-eval", "--epochs", "1", "--batch", "8",
                          "--replay", "2", "--json"])
        self.assertEqual(rc, 0, err.getvalue())
        result = json.loads(out.getvalue())
        self.assertEqual((result["half_life_h"], result["replay"], result["all"]["n"]), (6.0, 2, 10))  # 20% of 50: the last moderato runs
        self.assertIn("rem_cov", result["machines"]["moderato"])
        self.assertEqual(sorted(p.name for p in logs.iterdir()), before)
        self.assertFalse(weights_path(self.home, "qm").exists())
        self.assertFalse(runs_path(self.home, "qm").exists())


if __name__ == "__main__":
    unittest.main()
