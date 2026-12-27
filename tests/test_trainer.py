# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The optional trainer (skipped without PyTorch): its forward pass is the plain-Python one, it
learns from runs online, writes the weights the core reads, and runs once per queue."""

from __future__ import annotations

import importlib.util
import json
import math
import random
import tempfile
import unittest
import warnings
from dataclasses import replace
from pathlib import Path
from unittest import mock

from dasteam.machine_names import MachineNames
from dasteam.config import QueueConfig
from dasteam.queue.eventlog import QueueTrainLog
from dasteam.queue.model_weights import UNBOUNDED, Dims, ModelWeights, float32_up, write_weights
from old_weights import rewrite_as
from dasteam.queue.predictor import ModelPredictor, PredictorSwitch, ShardQuery, weights_path
from dasteam.queue.runrecord import Neighbour, RunRecord
from dasteam.queue.runstore import RunStoreWriter, runs_path
from dasteam.queue.scheduler import History
from dasteam.queue.eventlog import QueueTrainLog
from dasteam.queue.workload_model import model_tokens
from dasteam.queue.train_status import TrainStatus, read_status, status_path

HAVE_TORCH = importlib.util.find_spec("torch") is not None
if HAVE_TORCH:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")  # a CPU build without NumPy warns on import
        import torch
    from dasteam.train.model import ShardModel, Trainer, memory_target, peak_target, run_limits, start_weights
    from dasteam.train import serve as serve_module
    from dasteam.train.serve import (ReplayPool, StoreFollower, TrainerLock, TrainerRunning, lock_path, resumed_status,
                                     serve, weighted_sample)

NOW = 1_000_000.0
# The plain-Python pass computes in float64 from the float32 weights, PyTorch in float32: on the
# log1p-scale outputs (of order 1) they agree to this absolute tolerance.
TOLERANCE = 1e-5

BUILD = ("cargo", "build", "--release", "-p", "<N>")
# The default's estimate the runs' start events record: the cold default for a shard declaring
# 60 s on 1 core (`default_estimate(History([]), ...)`), what a prediction below asks with.
DFLT = (2.0, 4.0, 1.0, 60.0)
TEST = ("cargo", "test", "-p", "<N>")


def _run(kind: str, rng: random.Random, *, status: str = "done", neighbours: tuple = ()) -> RunRecord:
    """A synthetic run: a build holds ~6 GiB on 6 cores for ~120 s, a test ~1 GiB on 1 core for ~30 s."""
    if kind == "build":
        tokens, mem, cores, wall = BUILD, 6.0, 6.0, 120.0
    else:
        tokens, mem, cores, wall = TEST, 1.0, 1.0, 30.0
    wall *= rng.uniform(0.9, 1.1)
    n = int(wall // 2)
    return RunRecord(tokens=tokens, key_exact="p|" + " ".join(tokens), machine="mac1", start=NOW, wall_s=wall,
                     status=status, exit_code=0 if status == "done" else 1, interval_s=2.0,
                     mem_gib=tuple(mem * min(1.0, (i + 1) / 5) * rng.uniform(0.9, 1.1) for i in range(n)),
                     cpu_cores=tuple(cores * rng.uniform(0.8, 1.0) for _ in range(n)), neighbours=neighbours,
                     default=DFLT)


@unittest.skipUnless(HAVE_TORCH, "PyTorch is not installed (extra dasteam[train])")
class TestTrainer(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.home = Path(self._td.name)
        self.path = weights_path(self.home, "qm")

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_workload_quantities_and_neighbours_match_python_and_torch(self) -> None:
        torch.manual_seed(9)
        model = ShardModel(Dims())
        write_weights(self.path, model.dims, model.params(), written_at=NOW, steps=1)
        weights = ModelWeights(self.path)
        self.addCleanup(weights.close)
        spec = {"profile": "route", "key_workload": "workload:v1:batch",
                "workload": {"items": ["dep:framework/module"], "quantities": {"files": 12}}}
        quantities = [0, 12, 48]
        outputs = []
        for count in quantities:
            spec["workload"]["quantities"]["files"] = count
            tokens = model_tokens(spec)
            shards = [(tokens, "route", 0, DFLT, None), (("legacy:example",), None, 0, DFLT, None)]
            actual = weights.raw_outputs(shards, "worker")
            with torch.no_grad():
                expected = model.forward_set(shards, "worker").tolist()
                summed = model.token_sums([tokens, []]).tolist()
            for left, right in zip(actual, expected):
                for a, b in zip(left, right):
                    self.assertAlmostEqual(a, b, delta=TOLERANCE)
            for a, b in zip(weights.token_sum(tokens), summed[0]):
                self.assertAlmostEqual(a, b, delta=TOLERANCE)
            self.assertEqual(summed[1], [0.0] * model.dims.embed)
            outputs.append(actual[0])
        self.assertNotEqual(outputs[0], outputs[1])
        self.assertNotEqual(outputs[1], outputs[2])

    def test_records_of_another_vocabulary_are_not_learned_from(self) -> None:
        trainer = Trainer(self.path, seed=9)
        rec = _run("test", random.Random(4))
        self.assertTrue(trainer.trains_on(rec))
        self.assertFalse(trainer.trains_on(replace(rec, vocabulary=None)))  # stored before the one vocabulary

    def test_plain_python_forward_pass_equals_pytorch_on_the_same_weights(self) -> None:
        for per_machine in (False, True):
            torch.manual_seed(1)
            model = ShardModel(Dims(per_machine=per_machine))
            with torch.no_grad():
                for p in (model.profiles, model.machines, model.tokens, model.w3, model.b3):
                    p.normal_(0.0, 0.3)
            model.machine_rows = {"moderato": 3} if per_machine else {}  # mac1 has no row: zero
            write_weights(self.path, model.dims, model.params(), written_at=NOW, steps=0, machine_rows=model.machine_rows)
            w = ModelWeights(self.path)
            try:
                sets = [
                    [(BUILD, None, 0.0, DFLT, None)],
                    [(BUILD, "rust", 35.0, (6.0, 9.5, 6.0, 120.0), (12, 3 << 20)), (TEST, None, 4.0, DFLT, None),
                     ((), None, 0.0, (0.0,) * 4, (0, 0))],
                    [(("lake", "build", "VerexIR"), "lean", 600.0, (12.0, 14.0, 1.0, 900.0), (400, 9 << 30)),
                     (TEST, "rust", 1.5, DFLT, None)],
                ]
                for machine in ("mac1", "moderato"):
                    for shards in sets:
                        with torch.no_grad():
                            ref = model.forward_set(shards, machine).tolist()
                        got = w.raw_outputs(shards, machine)
                        for g_row, r_row in zip(got, ref):
                            for g, r in zip(g_row, r_row):
                                self.assertAlmostEqual(g, r, delta=TOLERANCE)
            finally:
                w.close()

    def test_machine_generic_by_default_and_per_machine_weights_are_not_resumed_generic(self) -> None:
        rng = random.Random(3)
        trainer = Trainer(self.path, seed=0)
        self.assertFalse(trainer.model.dims.per_machine)
        runs = [replace(_run("build", rng), machine=m) for m in ("allegro", "moderato") for _ in range(5)]
        trainer.consume(runs)
        trainer.save(NOW)
        self.assertEqual(float(trainer.model.machines.detach().abs().sum()), 0.0)  # no machine vector is learned
        with torch.no_grad():
            self.assertEqual(trainer.model.forward_set([(BUILD, None, 3.0, DFLT, None)], "allegro").tolist(),
                             trainer.model.forward_set([(BUILD, None, 3.0, DFLT, None)], "moderato").tolist())
        self.assertEqual(Trainer(self.path).steps, 10)
        other = Trainer(self.path, per_machine=True)
        other.consume(runs)
        self.assertGreater(float(other.model.machines.detach().abs().sum()), 0.0)
        other.save(NOW)
        back = Trainer(self.path)
        self.assertEqual((back.steps, back.model.dims.per_machine), (0, False))
        self.assertEqual(back.resume_note, "weights trained per machine: starting afresh")

    SHARDS = [(BUILD, "rust", 0.0, DFLT, (12, 3 << 20)), (TEST, None, 40.0, (1.0, 2.0, 1.0, 30.0), None),
              (("lake", "build"), "lean", 600.0, (12.0, 14.0, 1.0, 900.0), None)]

    def _outputs(self, machine: str) -> tuple:
        """Every output of the weights file for `SHARDS` (set and roll), as the dispatcher reads it."""
        w = ModelWeights(self.path)
        try:
            return (w.raw_outputs(self.SHARDS, machine),
                    [w.roll(t, prof, [TEST], machine, d, size) for t, prof, _, d, size in self.SHARDS])
        finally:
            w.close()

    def _generic_weights(self, version: int = 7) -> list[RunRecord]:
        rng = random.Random(3)
        trainer = Trainer(self.path, seed=0)
        runs = [replace(_run(kind, rng), machine=m) for m in ("allegro", "moderato") for kind in ("build", "test") * 5]
        trainer.consume(runs)
        trainer.save(NOW)
        rewrite_as(self.path, version)
        return runs

    def test_the_switch_to_per_machine_keeps_every_output_bit_for_bit(self) -> None:
        for version in (6, 7):  # 6: as the trainer wrote it before the machine names
            self._generic_weights(version)
            machines = ("allegro", "moderato", "adagio")
            before = {m: self._outputs(m) for m in machines}
            trainer = Trainer(self.path, per_machine=True)
            trainer.save(NOW)
            self.assertEqual({m: self._outputs(m) for m in machines}, before)
            self.assertEqual((trainer.steps, trainer.model.dims.per_machine, trainer.switched), (20, True, True))
            self.assertEqual(trainer.resume_note, "resumed at step 20, switched from machine-generic to per machine")
            sw = PredictorSwitch(QueueConfig(name="qm", predictor="model", predictor_per_machine=True), self.path,
                                 lambda _: None)
            self.addCleanup(sw.close)
            self.assertIsInstance(sw.predictor(History([]), NOW + 1), ModelPredictor)
            again = Trainer(self.path, per_machine=True)
            self.assertEqual((again.steps, again.switched), (20, False))

    def test_after_the_switch_a_machine_changes_another_only_through_the_shared_weights(self) -> None:
        runs = self._generic_weights()
        trainer = Trainer(self.path, per_machine=True)
        trainer.consume([r for r in runs if r.machine == "allegro"])
        trainer.save(NOW)
        self.assertEqual(trainer.model.machine_rows, {"allegro": 0})
        table = trainer.model.machines.detach()
        self.assertGreater(float(table[0].abs().sum()), 0.0)
        self.assertEqual(float(table[1:].abs().sum()), 0.0)
        allegro, moderato = self._outputs("allegro"), self._outputs("moderato")
        self.assertNotEqual(allegro, moderato)
        # moderato's outputs are those of the shared weights alone: the same file read machine-generic
        write_weights(self.path, Dims(), trainer.model.params(), written_at=NOW, steps=1)
        self.assertEqual(self._outputs("moderato"), moderato)

    def test_machines_get_rows_in_the_order_learned_from_and_keep_them(self) -> None:
        run = _run("test", random.Random(5))
        said: list[str] = []
        trainer = Trainer(self.path, Dims(machines=2, per_machine=True), exclude={"excluded": None}, say=said.append)
        # moderato and adagio shared a row when names were hashed to 16 rows
        trainer.consume([replace(run, machine=m) for m in ("excluded", "moderato", "adagio", "moderato")])
        self.assertEqual((trainer.model.machine_rows, said), ({"moderato": 0, "adagio": 1}, []))
        trainer.save(NOW)
        again = Trainer(self.path, per_machine=True, say=said.append)
        self.assertEqual(again.model.machine_rows, {"moderato": 0, "adagio": 1})
        again.step_batch([replace(run, machine="third"), replace(run, machine="third")])
        again.step(replace(run, machine="third"))
        self.assertEqual(again.model.machine_rows, {"moderato": 0, "adagio": 1})
        self.assertEqual(said, ["trainer: machine third gets no vector of its own: all 2 rows of the machine table "
                                "are taken; it is predicted with the zero vector"])
        again.save(NOW)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual(w.machine_vector("third"), (0.0,) * 4)

    def test_rows_of_a_version_6_per_machine_file_are_cleared(self) -> None:
        dims = Dims(per_machine=True)
        write_weights(self.path, dims, [0.5] * dims.param_count, written_at=NOW, steps=4)
        trainer = Trainer(self.path, per_machine=True)
        self.assertEqual((trainer.steps, trainer.switched), (4, False))
        self.assertEqual(float(trainer.model.machines.detach().abs().sum()), 0.0)

    def test_train_serve_writes_the_switched_weights_at_once(self) -> None:
        # the dispatcher refuses the machine-generic file as soon as the setting changes
        self._generic_weights()
        cfg = QueueConfig(name="qm", predictor="model", predictor_per_machine=True)
        with (mock.patch.object(serve_module, "serve"), mock.patch.object(serve_module, "limit_resources"),
              mock.patch.object(serve_module.signal, "signal"), mock.patch("sys.stderr")):
            self.assertEqual(serve_module.run_train_serve(self.home, self.home / "logs", cfg, MachineNames()), 0)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.steps, w.dims.per_machine), (20, True))

    def test_online_steps_learn_runs_and_the_core_reads_the_weights(self) -> None:
        rng = random.Random(7)
        trainer = Trainer(self.path, Dims(), lr=3e-3, seed=0)
        held_out = [_run("build", rng), _run("test", rng)]

        def loss() -> float:
            with torch.no_grad():
                return sum(float(trainer.model.run_loss(r)) for r in held_out)

        before = loss()
        nb = (Neighbour(tokens=TEST, offset_s=-5.0),)
        runs = [_run(rng.choice(["build", "test"]), rng, neighbours=nb if i % 3 == 0 else ()) for i in range(400)]
        self.assertEqual(trainer.consume(runs), 400)
        self.assertLess(loss(), before / 3)
        # cancelled runs, runs without a series and runs without the default's estimate take no step
        empty = RunRecord(BUILD, "p|x", "mac1", NOW, 1.0, "done", 0, 1.0, (), (), (), default=DFLT)
        self.assertEqual(trainer.consume([_run("build", rng, status="cancelled"), empty,
                                          replace(_run("build", rng), default=None)]), 0)
        trainer.save(NOW)

        sw = PredictorSwitch(QueueConfig(name="qm", predictor="model"), self.path, lambda _: None)
        try:
            pred = sw.predictor(History([]), NOW + 1)
            self.assertIsInstance(pred, ModelPredictor)
            self.assertEqual(pred.weights.steps, 400)
            spec = {"key_exact": "p|x", "key_family": "p|x", "expected_s": 60.0, "cores": 1}
            build, test = pred.need([ShardQuery(spec, BUILD, 0.0), ShardQuery(spec, TEST, 0.0)], "mac1")
            self.assertGreater(build.mem_hi_gib, test.mem_hi_gib)
            self.assertGreater(build.peak_gib, 3 * test.peak_gib)
            self.assertGreater(build.cores, 2 * test.cores)
            self.assertGreater(build.remaining_s, 2 * test.remaining_s)
        finally:
            sw.close()

        # a new trainer resumes from the file
        again = Trainer(self.path)
        self.assertEqual((again.steps, again.model.dims), (400, Dims()))
        self.assertEqual(again.model.params(), trainer.model.params())

    def test_the_differences_leave_every_other_parameter_on_the_course_it_had_without_them(self) -> None:
        # The steps of the trainer before the differences, written out: one loss, one clip and one
        # Adam over the parameters of a version 7 file. Same seed, runs and weights: same bits.
        def runs() -> list[RunRecord]:
            rng = random.Random(11)
            nb = (Neighbour(tokens=TEST, offset_s=-5.0),)
            return [replace(_run(kind, rng, neighbours=nb if i % 2 else ()), machine=m, peak_gib=5.0, peak_at_s=4.0)
                    for i in range(20) for kind, m in (("build", "allegro"), ("test", "moderato"))]

        new = Trainer(self.path, per_machine=True, seed=2)
        before = Trainer(self.path, per_machine=True, seed=2)
        old = before.model.network()
        opt = torch.optim.Adam(old, lr=1e-3)

        def step(recs: list[RunRecord], weights: list[float] | None) -> None:
            for r in recs:
                before.assign_row(r.machine)
            stacked = torch.stack([before.model.run_loss(r) for r in recs])
            loss = stacked.mean() if weights is None else (stacked * torch.tensor(weights)).mean()
            opt.zero_grad()
            loss.backward()
            torch.nn.utils.clip_grad_norm_(old, 1.0)
            opt.step()

        batches = [runs()[i:i + 4] for i in range(0, 40, 4)]
        for i, batch in enumerate(batches):
            weights = [1.0, 0.5, 0.25, 1.0] if i % 2 else None
            new.step_batch(batch, weights)
            step(batch, weights)
        for r in runs()[:10]:
            new.step(r)
            step([r], None)
        kept = Dims(per_machine=True).param_count_of(7)
        self.assertEqual(new.model.params()[:kept], before.model.params()[:kept])
        self.assertGreater(float(new.model.w3.detach().abs().sum()), 0.0)  # and they did learn
        self.assertEqual(float(before.model.w3.detach().abs().sum()), 0.0)

    def test_an_untrained_model_answers_the_history_and_a_step_moves_the_peak_by_the_difference(self) -> None:
        trainer = Trainer(self.path, seed=0)
        trainer.save(NOW)
        shard = (TEST, None, [BUILD], "mac1", (0.61, 1.37, 2.0, 30.0), None)

        def roll() -> tuple[float, ...]:
            w = ModelWeights(self.path)
            try:
                return w.roll(*shard)
            finally:
                w.close()

        self.assertEqual(roll()[6:], (0.61, 1.37))  # bit for bit
        trainer.consume([_run("test", random.Random(1)) for _ in range(20)])
        trainer.save(NOW)
        with torch.no_grad():
            y = trainer.model.forward_set([(TEST, None, 0.0, shard[4], None), (BUILD, None, 0.0, DFLT, None)], "mac1")[0]
            diffs = (y[6:] - torch.log1p(torch.tensor(shard[4][:2]))).tolist()
        got = roll()
        for base, diff, value in zip(shard[4], diffs, got[6:]):
            self.assertGreater(abs(diff), 1e-3)
            self.assertAlmostEqual(math.log1p(value) - math.log1p(base), diff, delta=TOLERANCE)

    def test_the_trainer_resumes_a_version_7_file_and_writes_version_9(self) -> None:
        self._generic_weights(7)
        w = ModelWeights(self.path)
        kept = w.params()
        w.close()
        trainer = Trainer(self.path)
        self.assertEqual((trainer.steps, trainer.model.params()), (20, kept))
        self.assertEqual(float(trainer.model.w3.detach().abs().sum() + trainer.model.b3.detach().abs().sum()), 0.0)
        before = self._outputs("mac1")
        trainer.save(NOW)
        self.assertEqual(self._outputs("mac1"), before)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.steps, w.params()), (9, 20, kept))
        self.assertEqual(w.limits, UNBOUNDED)  # a file without a trained range gives no bound

    @staticmethod
    def _targets(rec: RunRecord) -> list[float]:
        """The largest `log1p` target of each output of a run, from the definitions in plain Python:
        memory (`memory_target`), CPU, the time left at the first slot, the peak (`peak_target`)."""
        n = min(len(rec.mem_gib), len(rec.cpu_cores))
        per_quantity = [math.log1p(max(memory_target(rec, n))), math.log1p(max(rec.cpu_cores[:n])),
                        math.log1p(rec.wall_s), math.log1p(max(peak_target(rec, n)))]
        return [v for v in per_quantity for _ in range(2)]

    def test_the_trainer_records_the_range_its_runs_were_fitted_to_and_saves_it(self) -> None:
        rng = random.Random(5)
        small, big = _run("test", rng), _run("build", rng)
        trainer = Trainer(self.path, seed=0)
        self.assertEqual(trainer.limits, [0.0] * 8)
        trainer.consume([small])
        for got, want in zip(trainer.limits, self._targets(small)):
            self.assertAlmostEqual(got, want, delta=TOLERANCE)
        self.assertEqual(trainer.limits[0::2], trainer.limits[1::2])  # a quantity's quantiles share a target
        trainer.step_batch([big, small])
        for got, want in zip(trainer.limits, [max(a, b) for a, b in zip(self._targets(small), self._targets(big))]):
            self.assertAlmostEqual(got, want, delta=TOLERANCE)
        trainer.save(NOW)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual(w.limits, tuple(float32_up(v) for v in trainer.limits))  # stored as float32, rounded up
        # it resumes with the range, and a smaller run leaves it, a larger one widens it
        again = Trainer(self.path, seed=0)
        self.assertEqual(again.limits, list(w.limits))
        before = list(again.limits)
        again.consume([small])
        self.assertEqual(again.limits, before)
        longer = replace(big, wall_s=big.wall_s * 10)
        again.consume([longer])
        self.assertEqual(again.limits[:4] + again.limits[6:], before[:4] + before[6:])
        self.assertGreater(again.limits[4], before[4])
        self.assertAlmostEqual(again.limits[4], math.log1p(longer.wall_s), delta=TOLERANCE)

    def test_the_range_of_a_run_is_the_largest_target_the_model_is_fitted_to(self) -> None:
        rng = random.Random(8)
        for kind in ("build", "test"):
            rec = _run(kind, rng)
            n = min(len(rec.mem_gib), len(rec.cpu_cores))
            t = torch.arange(n, dtype=torch.float32) * float(rec.interval_s)
            want = ShardModel.targets(rec, n, t).max(0).values.repeat_interleave(2).tolist()
            got = run_limits(rec)
            assert got is not None
            for a, b in zip(got, want):
                self.assertAlmostEqual(a, b, delta=TOLERANCE)
        self.assertIsNone(run_limits(replace(rec, default=None)))
        self.assertIsNone(run_limits(replace(rec, mem_gib=())))

    def test_a_run_that_is_not_learned_from_does_not_widen_the_range(self) -> None:
        rng = random.Random(6)
        trainer = Trainer(self.path, seed=0, exclude={"mac1": None})
        trainer.consume([_run("build", rng), replace(_run("build", rng), machine="mac1", status="cancelled")])
        self.assertEqual((trainer.steps, trainer.limits), (0, [0.0] * 8))
        trainer = Trainer(self.path, seed=0)
        trainer.consume([_run("build", rng, status="cancelled"), replace(_run("build", rng), vocabulary=None),
                         replace(_run("build", rng), default=None)])
        self.assertEqual((trainer.steps, trainer.limits), (0, [0.0] * 8))

    def test_a_trainer_resumed_from_a_file_without_a_range_gives_none(self) -> None:
        rng = random.Random(7)
        self._generic_weights(8)  # a version 8 file: trained, but its range was not kept
        trainer = Trainer(self.path, seed=0)
        self.assertEqual(trainer.limits, [math.inf] * 8)
        trainer.consume([_run("build", rng)])
        self.assertEqual(trainer.limits, [math.inf] * 8)  # what the file was trained on is unknown
        trainer.save(NOW)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.limits), (9, UNBOUNDED))
        self.assertEqual(w.answered([1e30] * 8), (True,) * 8)

    def test_excluded_runs_take_no_step(self) -> None:
        rng = random.Random(4)
        trainer = Trainer(self.path, exclude={"moderato": NOW, "mac2": None}, seed=0)
        before = trainer.model.params()
        excluded = [replace(_run("build", rng), machine="moderato", start=NOW - 1.0),
                    replace(_run("build", rng), machine="mac2", start=NOW + 100.0)]
        self.assertEqual(trainer.consume(excluded), 0)
        self.assertEqual(trainer.model.params(), before)
        self.assertEqual(trainer.consume([replace(_run("build", rng), machine="moderato", start=NOW),
                                          replace(_run("build", rng), machine="allegro", start=0.0)]), 2)

    def test_the_slot_of_the_peak_learns_at_least_the_peak(self) -> None:
        run = replace(_run("test", random.Random(2)), interval_s=2.0, mem_gib=(1.0, 2.0, 1.0), cpu_cores=(1.0,) * 3)
        self.assertEqual(memory_target(run, 3), [1.0, 2.0, 1.0])  # no peak known
        self.assertEqual(memory_target(replace(run, peak_gib=5.0, peak_at_s=2.5), 3), [1.0, 5.0, 1.0])
        self.assertEqual(memory_target(replace(run, peak_gib=5.0), 3), [1.0, 2.0, 5.0])  # when unknown: the last slot
        self.assertEqual(memory_target(replace(run, peak_gib=5.0, peak_at_s=99.0), 3), [1.0, 2.0, 5.0])
        self.assertEqual(memory_target(replace(run, peak_gib=1.5, peak_at_s=2.5), 3), [1.0, 2.0, 1.0])  # below the slot
        # trained on runs whose peak exceeds every slot, the high quantile learns the peak
        rng = random.Random(6)
        trainer = Trainer(self.path, lr=1e-2, seed=0)
        runs = [replace(_run("test", rng), peak_gib=8.0, peak_at_s=4.0) for _ in range(300)]
        trainer.consume(runs)
        with torch.no_grad():
            y = trainer.model.forward_set([(TEST, None, 4.0, DFLT, None)], "mac1")[0]
        self.assertGreater(float(torch.expm1(y[1])), 4.0)  # memory at q_hi, near the 8 GiB peak
        self.assertLess(float(torch.expm1(y[0])), 2.0)  # the median stays at the slot level, ~1 GiB

    def test_the_peak_output_learns_the_peak_over_the_remaining_run(self) -> None:
        run = replace(_run("test", random.Random(2)), interval_s=2.0, mem_gib=(1.0, 3.0, 1.0), cpu_cores=(1.0,) * 3)
        self.assertEqual(peak_target(run, 3), [3.0, 3.0, 1.0])  # no peak known: the largest slot from t on
        self.assertEqual(peak_target(run, 2), [3.0, 3.0])
        self.assertEqual(peak_target(replace(run, cpu_cores=(1.0,)), 1), [3.0])  # later slots count
        self.assertEqual(peak_target(replace(run, peak_gib=5.0, peak_at_s=2.5), 3), [5.0, 5.0, 1.0])
        self.assertEqual(peak_target(replace(run, peak_gib=5.0, peak_at_s=2.0), 3), [5.0, 5.0, 1.0])  # at t: counts
        self.assertEqual(peak_target(replace(run, peak_gib=5.0), 3), [5.0, 5.0, 5.0])  # when unknown: throughout
        self.assertEqual(peak_target(replace(run, peak_gib=2.0, peak_at_s=0.5), 3), [3.0, 3.0, 1.0])  # below the slots
        # trained on runs that peak briefly at 8 GiB at 10 s, the peak output at the start learns the
        # peak, at the median too, while the memory of the slot at the start stays at its ~1 GiB
        rng = random.Random(6)
        trainer = Trainer(self.path, lr=1e-2, seed=0)
        runs = [replace(_run("test", rng), peak_gib=8.0, peak_at_s=10.0) for _ in range(300)]
        trainer.consume(runs)
        with torch.no_grad():
            y = trainer.model.forward_set([(TEST, None, 0.0, DFLT, None)], "mac1")[0]
        self.assertGreater(float(torch.expm1(y[6])), 6.0)  # peak at q_lo
        self.assertGreater(float(torch.expm1(y[7])), 6.0)  # peak at q_hi
        self.assertLess(float(torch.expm1(y[1])), 2.0)  # the slot's memory at q_hi

    def test_each_runs_start_counts_the_same_for_remaining_time_and_peak(self) -> None:
        self.assertEqual(start_weights(1), [1.0])
        self.assertEqual(start_weights(5), [0.5, 0.125, 0.125, 0.125, 0.125])
        # 70% of the runs take 10 s and peak at 1 GiB, 30% take 200 s and peak at 8 GiB: at the start
        # the 0.9 quantiles are the long runs' (a run's start weighted 1/n of the run would leave
        # the long runs ~2% of the start's weight, and both quantiles at the short runs')
        rng = random.Random(5)

        def run(long: bool) -> RunRecord:
            wall = (200.0 if long else 10.0) * rng.uniform(0.95, 1.05)
            n = int(wall // 2)
            return RunRecord(TEST, "p|x", "mac1", NOW, wall, "done", 0, 2.0, (1.0,) * n, (1.0,) * n, (),
                             peak_gib=8.0 if long else 1.0, peak_at_s=wall / 2, default=DFLT)

        trainer = Trainer(self.path, lr=3e-3, seed=0)
        trainer.consume([run(rng.random() < 0.3) for _ in range(300)])
        with torch.no_grad():
            y = [float(v) for v in torch.expm1(trainer.model.forward_set([(TEST, None, 0.0, DFLT, None)], "mac1")[0])]
        self.assertLess(y[4], 40.0)  # remaining time at q_lo: a short run's
        self.assertGreater(y[5], 100.0)  # remaining time at q_hi: a long run's
        self.assertLess(y[6], 3.0)  # peak at q_lo: a short run's
        self.assertGreater(y[7], 5.0)  # peak at q_hi: a long run's

    def test_the_input_size_is_learned_and_predicted_from_the_spec(self) -> None:
        # the same command and default's estimate; runs with large inputs (200 files, 2 GiB) peak
        # at 8 GiB and take ~120 s, runs with small ones (2 files, 1 MiB) at 1 GiB and ~20 s, runs
        # without a size either way: trained online through `run_loss`, read back by the model
        # predictor from the spec's `inputs_size`, the large inputs' estimates are the higher
        rng = random.Random(8)
        big, small = (200, 2 << 30), (2, 1 << 20)

        def run(size: tuple[int, int] | None, large: bool) -> RunRecord:
            wall = (120.0 if large else 20.0) * rng.uniform(0.95, 1.05)
            n = int(wall // 2)
            mem = 8.0 if large else 1.0
            files, nbytes = size if size is not None else (None, None)
            return RunRecord(TEST, "p|x", "mac1", NOW, wall, "done", 0, 2.0, (mem,) * n, (1.0,) * n, (),
                             peak_gib=mem, peak_at_s=wall / 2, default=DFLT, input_files=files, input_bytes=nbytes,
                             input_unknown=None if size is None else 0)

        self.assertEqual(run(big, True).input_size, big)
        self.assertIsNone(run(None, True).input_size)
        self.assertIsNone(replace(run(big, True), input_bytes=None).input_size)
        trainer = Trainer(self.path, lr=3e-3, seed=0)
        runs = []
        for _ in range(400):
            large = rng.random() < 0.5
            runs.append(run(rng.choice([big if large else small, None]), large))
        self.assertEqual(trainer.consume(runs), 400)
        trainer.save(NOW)
        sw = PredictorSwitch(QueueConfig(name="qm", predictor="model"), self.path, lambda _: None)
        try:
            pred = sw.predictor(History([]), NOW + 1)
            self.assertIsInstance(pred, ModelPredictor)
            spec = {"key_exact": "p|x", "key_family": "p|x", "expected_s": 60.0, "cores": 1}
            need = {name: pred.need([ShardQuery({**spec, **extra}, TEST, 0.0)], "mac1")[0] for name, extra in (
                ("big", {"inputs_size": {"files": big[0], "bytes": big[1], "unknown": 0}}),
                ("small", {"inputs_size": {"files": small[0], "bytes": small[1], "unknown": 0}}),
                ("none", {}))}
            self.assertGreater(need["big"].peak_gib, 3 * need["small"].peak_gib)
            self.assertGreater(need["big"].remaining_s, 2 * need["small"].remaining_s)
            # unsized: the mix of both, so its median is no more than the large ones', its high value theirs
            self.assertLess(need["none"].peak_gib, need["big"].peak_gib)
            self.assertGreater(need["none"].peak_hi_gib, 3 * need["small"].peak_gib)
        finally:
            sw.close()

    def test_weights_of_version_4_are_not_resumed(self) -> None:
        v4 = Dims(scalars=6)  # as the version 4 trainer wrote it: no input size
        write_weights(self.path, v4, [0.0] * v4.param_count, written_at=NOW, steps=9)
        raw = bytearray(self.path.read_bytes())
        raw[8:12] = (4).to_bytes(4, "little")
        self.path.write_bytes(bytes(raw))
        trainer = Trainer(self.path)
        self.assertEqual((trainer.steps, trainer.model.dims), (0, Dims()))
        self.assertEqual(trainer.resume_note, "weights invalid (format version 4 is retired (version 6: one vocabulary for every shard)): starting afresh")
        trainer.save(NOW)
        self.assertEqual(Trainer(self.path).resume_note, "resumed at step 0")

    def test_a_run_is_known_by_tokens_and_declared_profile_not_its_key(self) -> None:
        model = ShardModel(Dims())
        with torch.no_grad():
            model.profiles.normal_(0.0, 0.3)
        run = _run("build", random.Random(1))
        with torch.no_grad():
            base = float(model.run_loss(run))
            self.assertEqual(float(model.run_loss(replace(run, key_exact="other|cargo build"))), base)
            # the profile is the record's own field, never parsed out of its key
            self.assertEqual(float(model.run_loss(replace(run, key_exact="profile:rust|cargo build"))), base)
            self.assertNotEqual(float(model.run_loss(replace(run, profile="rust"))), base)

    def test_one_trainer_per_queue(self) -> None:
        with TrainerLock(lock_path(self.home, "qm")):
            with self.assertRaises(TrainerRunning):
                with TrainerLock(lock_path(self.home, "qm")):
                    pass
            with TrainerLock(lock_path(self.home, "other")):
                pass
        with TrainerLock(lock_path(self.home, "qm")):
            pass

    def test_serve_writes_the_weights_once_per_poll_with_new_runs(self) -> None:
        rng = random.Random(3)
        batches = [[_run("build", rng), _run("test", rng)], [], [_run("test", rng)]]
        saved: list[int] = []
        trainer = Trainer(self.path, Dims(), seed=0)
        orig_save = trainer.save

        def save(now: float) -> None:
            orig_save(now)
            saved.append(trainer.steps)

        trainer.save = save  # type: ignore[method-assign]
        serve(trainer, lambda: batches.pop(0), stop=lambda: not batches, clock=lambda: NOW,
              sleep=lambda _: None)
        self.assertEqual(saved, [2, 3])
        w = ModelWeights(self.path)
        self.assertEqual(w.steps, 3)
        w.close()


    def test_serve_writes_the_status_file_with_the_weights(self) -> None:
        rng = random.Random(4)
        early = replace(_run("test", rng), machine="moderato", start=NOW - 100)  # before moderato's bound: left out
        later = replace(_run("build", rng), start=NOW + 50)
        batches = [[_run("build", rng), early, later], [], [_run("test", rng, status="cancelled")]]
        trainer = Trainer(self.path, Dims(), exclude={"moderato": NOW}, seed=0)
        spath = status_path(self.home, "qm")
        status = resumed_status(trainer, spath, self.home / "logs", QueueConfig(name="qm"), MachineNames())
        serve(trainer, lambda: batches.pop(0), stop=lambda: not batches, clock=lambda: NOW + 60, sleep=lambda _: None,
              status=status, status_file=spath)
        d = read_status(spath)
        assert d is not None
        self.assertEqual((d["runs"], d["by_machine"], d["excluded"], d["exclude"]),
                         (2, {"mac1": 2}, {"moderato": 1}, {"moderato": NOW}))
        self.assertEqual((d["first_start"], d["last_start"], d["steps"], d["born"], d["last_step_at"]),
                         (NOW, NOW + 50, 2, NOW + 60, NOW + 60))
        self.assertEqual(d["loss_hourly"][0][2], 2)
        # resumed from these weights: the file continues; a file ahead of the weights is not theirs
        again = resumed_status(Trainer(self.path, exclude={"moderato": NOW}), spath, self.home / "logs", QueueConfig(name="qm"), MachineNames())
        self.assertEqual((again.runs, again.born), (2, NOW + 60))
        TrainStatus(runs=9, steps=99).write(spath, NOW)
        none = resumed_status(Trainer(self.path), spath, self.home / "logs", QueueConfig(name="qm"), MachineNames())
        self.assertEqual((none.runs, none.born, none.recovered), (0, None, "none: weights trained before the status file"))
        log = QueueTrainLog(self.home / "logs", "qm")
        log.line(NOW, phase="init", event="start", covered_from=NOW - 500)
        log.line(NOW + 1, phase="init", event="end", steps=1, used={"mac1": 7}, excluded={})
        rec = resumed_status(Trainer(self.path), spath, self.home / "logs", QueueConfig(name="qm"), MachineNames())
        self.assertEqual((rec.runs, rec.born, rec.first_start, rec.recovered), (7, NOW + 1, NOW - 500, "trainer log"))
        fresh = resumed_status(Trainer(self.home / "none.bin"), spath, self.home / "logs", QueueConfig(name="qm"), MachineNames())
        self.assertEqual((fresh.runs, fresh.born), (0, None))  # afresh: born at its first save
        recency = resumed_status(Trainer(self.home / "none.bin"), spath, self.home / "logs",
                                 QueueConfig(name="qm", train_half_life_h=12.0), MachineNames())
        self.assertEqual((recency.half_life_h, fresh.half_life_h), (12.0, None))  # shown only when runs fade

    def test_follower_gives_each_stored_run_once(self) -> None:
        rng = random.Random(5)
        path = runs_path(self.home, "qm")
        follower = StoreFollower(path)
        try:
            self.assertEqual(follower(), [])  # no store yet
            with RunStoreWriter(path, sets=2, ways=2, ring=3, slot_bytes=8192) as w:
                first = [_run("build", rng), _run("test", rng)]
                for r in first:
                    w.append(r)
                self.assertEqual([r.key_exact for r in follower()], [r.key_exact for r in first])
                self.assertEqual(follower(), [])
                late = _run("test", rng)
                w.append(late)
                self.assertEqual(follower(), [late])
            fresh = StoreFollower(path)
            self.assertEqual(fresh.last_seq(), follower.seq)
            fresh.close()
        finally:
            follower.close()

    def test_weighted_sample_draws_by_weight_without_replacement(self) -> None:
        rng = random.Random(11)
        entries = [(0.0, "new"), (math.log(0.25), "old")] + [(math.log(1e-9), f"x{i}") for i in range(8)]
        counts: dict[str, int] = {}
        for _ in range(4000):
            got = weighted_sample(entries, 1, rng)
            counts[got[0]] = counts.get(got[0], 0) + 1
        self.assertAlmostEqual(counts["new"] / 4000, 0.8, delta=0.03)  # 1 / (1 + 0.25)
        self.assertAlmostEqual(counts.get("old", 0) / 4000, 0.2, delta=0.03)
        self.assertEqual(sorted(weighted_sample(entries[:2], 5, rng)), ["new", "old"])  # each at most once
        self.assertEqual(weighted_sample(entries[:2], 2, rng, valid=lambda x: x != "new"), ["old"])
        self.assertEqual(weighted_sample(entries, 0, rng), [])

    def test_replay_pool_fades_like_train_init_and_skips_reused_slots(self) -> None:
        def run(start: float) -> RunRecord:
            return RunRecord(TEST, "p|x", "mac1", start, 4.0, "done", 0, 2.0, (1.0, 1.0), (1.0, 1.0), ())

        stored = {(0, 0): (1, run(NOW - 6 * 3600.0)), (0, 1): (2, run(NOW)), (1, 0): (3, run(NOW + 60.0))}

        def fetch(idx: int, pos: int, seq: int) -> RunRecord | None:
            got = stored.get((idx, pos))
            return got[1] if got is not None and got[0] == seq else None

        for half_life, share in ((6.0, 1 / 3), (0.0, 1 / 2)):  # the run 6 h older weighs 1/2, or the same
            pool = ReplayPool(lambda r: r.status == "done", half_life, random.Random(3))
            for (idx, pos), (seq, rec) in stored.items():
                pool.add(seq, idx, pos, rec)
            pool.add(4, 2, 0, replace(run(NOW), status="cancelled"))  # not learned from: not in the pool
            self.assertEqual(len(pool), 3)
            old = sum(1 for _ in range(3000) if pool.draw(1, 2, fetch)[0].start < NOW - 3600.0)
            self.assertAlmostEqual(old / 3000, share, delta=0.03)
            self.assertEqual(len(pool.draw(5, 2, fetch)), 2)  # only runs written up to seq 2
        stored[(0, 0)] = (9, run(NOW))  # the slot now holds another run
        self.assertEqual([r.start for r in pool.draw(3, 3, fetch)].count(NOW - 6 * 3600.0), 0)
        self.assertEqual(len(pool), 2)  # the reused slot's entry is forgotten

    def test_online_steps_take_the_new_runs_and_a_replay_sample_of_older_stored_runs(self) -> None:
        rng = random.Random(9)
        path = runs_path(self.home, "qm")
        trainer = Trainer(self.path, Dims(), seed=0)
        batches: list[list[RunRecord]] = []
        orig = trainer.step_batch

        def step_batch(recs, weights=None):  # type: ignore[no-untyped-def]
            batches.append(list(recs))
            return orig(recs, weights)

        trainer.step_batch = step_batch  # type: ignore[method-assign]
        pool = ReplayPool(trainer.trains_on, 24.0, random.Random(1))
        follower = StoreFollower(path, pool=pool)
        try:
            with RunStoreWriter(path, sets=2, ways=2, ring=8, slot_bytes=8192) as w:
                old = [replace(_run("test", rng), start=NOW - 60.0 * i) for i in range(5)]
                for r in old:
                    w.append(r)
                follower.skip_to_end()
                self.assertEqual(len(pool), 5)
                new = [replace(_run("build", rng), start=NOW + 10.0), replace(_run("build", rng), start=NOW + 20.0)]
                for r in new:
                    w.append(r)
                polls = [True]
                log = QueueTrainLog(self.home, "qm")
                serve(trainer, follower, stop=lambda: not polls.pop() if polls else True, clock=lambda: NOW,
                      sleep=lambda _: None, log=log, replay=lambda: follower.sample(4))
        finally:
            follower.close()
        self.assertEqual(len(batches), 1)  # one step for the poll's runs
        self.assertEqual(batches[0][:2], new)
        replayed = batches[0][2:]
        self.assertEqual(len(replayed), 4)
        self.assertTrue(all(r in old for r in replayed))  # older stored runs, each at most once
        self.assertEqual(len({r.start for r in replayed}), 4)
        self.assertEqual(trainer.steps, 1)
        line = json.loads((self.home / "queue-qm-train.jsonl").read_text().splitlines()[-1])
        self.assertEqual((line["runs"], line["replayed"], line["steps"]), (2, 4, 1))


if __name__ == "__main__":
    unittest.main()
