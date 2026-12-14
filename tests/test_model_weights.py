from __future__ import annotations

import math
import os
import random
import struct
import tempfile
import unittest
from pathlib import Path

from dasteam.config import QueueConfig
from dasteam.queue.model_weights import (
    HEADER_SIZE, Dims, ModelWeights, WeightsInvalid, bucket, default_inputs, key_profile, write_weights,
)
from dasteam.queue.predictor import DefaultPredictor, ModelPredictor, PredictorSwitch, ShardQuery, default_estimate
from dasteam.queue.scheduler import History

NOW = 1_000_000.0
TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
D = (1.5, 3.0, 2.0, 40.0)  # a default's estimate: typical and high peak GiB, cores, expected s


def _params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    # float32-exact values so the reference below works on the stored numbers
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


def _reference(dims: Dims, p: list[float], shards: list[tuple[list[str], str | None, float, tuple[float, ...]]],
               machine: str) -> list[list[float]]:
    """The model written out from its definition, on the flat parameter list."""
    blocks: dict[str, list[float]] = {}
    off = 0
    for name, n in dims.sections():
        blocks[name] = p[off:off + n]
        off += n
    e = dims.embed

    def tok_sum(toks: list[str]) -> list[float]:
        v = [0.0] * e
        for t in toks:
            b = bucket(t, dims.buckets)
            v = [v[k] + blocks["tokens"][b * e + k] for k in range(e)]
        return v

    sums = [tok_sum(t) for t, _, _, _ in shards]
    mb = bucket(machine, dims.machines)
    mvec = blocks["machines"][mb * dims.machine_dim:(mb + 1) * dims.machine_dim] if dims.per_machine else [0.0] * dims.machine_dim
    outs = []
    for i, (_, prof, elapsed, default) in enumerate(shards):
        shard = list(sums[i])
        if prof:
            pb = bucket(prof, dims.profiles)
            shard = [shard[k] + blocks["profiles"][pb * e + k] for k in range(e)]
        others = [sums[j] for j in range(len(shards)) if j != i]
        neigh = [sum(o[k] for o in others) / len(others) for k in range(e)] if others else [0.0] * e
        x = shard + neigh + [math.log1p(elapsed), math.log1p(len(others))] + [math.log1p(v) for v in default] + mvec
        h = []
        for r in range(dims.hidden):
            z = blocks["b1"][r] + sum(blocks["w1"][r * dims.inputs + c] * x[c] for c in range(dims.inputs))
            h.append(max(0.0, z))
        outs.append([blocks["b2"][o] + sum(blocks["w2"][o * dims.hidden + c] * h[c] for c in range(dims.hidden))
                     for o in range(dims.outputs)])
    return outs


class TestWeightsFile(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.dir = Path(self._td.name)
        self.path = self.dir / "queue-qm-weights.bin"

    def tearDown(self) -> None:
        self._td.cleanup()

    def test_planned_sizes(self) -> None:
        d = Dims()
        self.assertEqual((d.buckets, d.embed, d.hidden, d.outputs, d.inputs), (1024, 16, 48, 8, 42))
        self.assertEqual(dict(d.sections())["tokens"], 16384)
        # about 20,000 as planned (the peak output: 2 x (48 + 1) more; the default's estimate: 4 x 48 more)
        self.assertEqual(d.param_count, 19928)
        write_weights(self.path, d, [0.0] * d.param_count, written_at=NOW, steps=0)
        self.assertEqual(self.path.stat().st_size, HEADER_SIZE + 4 * 19928)

    def test_forward_pass_follows_the_definition(self) -> None:
        p = _params(TINY, 1)
        write_weights(self.path, TINY, p, written_at=NOW, steps=7)
        w = ModelWeights(self.path)
        try:
            self.assertEqual((w.dims, w.steps, w.written_at), (TINY, 7, NOW))
            shards = [(["cargo", "build", "-p", "<N>"], None, 0.0, D), (["lake", "build"], "lean", 120.0, (0.5, 0.75, 1.0, 9.0)),
                      ([], None, 3.0, (2.0, 4.0, 0.25, 60.0))]
            for subset in (shards[:1], shards):
                got = w.raw_outputs(subset, "mac1")
                want = _reference(TINY, p, list(subset), "mac1")
                for g, r in zip(got, want):
                    for a, b in zip(g, r):
                        self.assertAlmostEqual(a, b, places=12)
            pred = w.predict(shards, "mac1")
            for row, raw in zip(pred, w.raw_outputs(shards, "mac1")):
                vals = [math.expm1(max(0.0, t)) for t in raw]
                self.assertEqual(len(row), 8)  # memory, CPU, remaining time, peak over the remaining run
                for i in range(0, 8, 2):
                    self.assertEqual(row[i:i + 2], (min(vals[i:i + 2]), max(vals[i:i + 2])))
        finally:
            w.close()

    def test_dimensions_come_from_the_header(self) -> None:
        big = Dims(buckets=2048, embed=8, profiles=16, machines=4, machine_dim=3, hidden=32, q_lo=0.25, q_hi=0.95)
        p = _params(big, 2)
        write_weights(self.path, big, p, written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        try:
            self.assertEqual(w.dims, big)
            got = w.raw_outputs([(["a", "b"], None, 5.0, D), (["c"], None, 1.0, D)], "m")
            self.assertAlmostEqual(got[1][3], _reference(big, p, [(["a", "b"], None, 5.0, D), (["c"], None, 1.0, D)], "m")[1][3],
                                   places=12)
        finally:
            w.close()

    def _corrupt(self, at: int, data: bytes) -> None:
        raw = bytearray(self.path.read_bytes())
        raw[at:at + len(data)] = data
        self.path.write_bytes(bytes(raw))

    def test_invalid_files_are_refused_with_their_reason(self) -> None:
        cases = [
            (lambda: self._corrupt(HEADER_SIZE + 40, b"\x7f\x7f"), "bad checksum"),
            (lambda: self._corrupt(8, struct.pack("<I", 1)), "unknown format version 1"),
            (lambda: self._corrupt(8, struct.pack("<I", 2)), "unknown format version 2"),  # before the peak output
            (lambda: self._corrupt(8, struct.pack("<I", 3)), "unknown format version 3"),  # before the default's input
            (lambda: self._corrupt(48, struct.pack("<I", 2)), "unknown flags 0x2"),
            (lambda: self._corrupt(0, b"XXXXXXXX"), "not a weights file"),
            (lambda: self.path.write_bytes(self.path.read_bytes()[:-4]), "does not fit"),
            (lambda: self.path.write_bytes(self.path.read_bytes()[:60]), "short file"),
        ]
        for spoil, reason in cases:
            write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=0)
            spoil()
            with self.assertRaisesRegex(WeightsInvalid, reason):
                ModelWeights(self.path)

    def test_machine_generic_by_default_per_machine_on_request(self) -> None:
        shards = [(["cargo", "build"], None, 10.0, D), (["lake", "build"], None, 0.0, D)]
        for dims in (TINY, Dims(**{**TINY.__dict__, "per_machine": True})):
            p = _params(dims, 6)  # a machine table of non-zero rows in both
            write_weights(self.path, dims, p, written_at=NOW, steps=1)
            w = ModelWeights(self.path)
            try:
                self.assertEqual(w.dims, dims)
                outs = {m: w.raw_outputs(shards, m) for m in ("allegro", "largo")}  # buckets 1 and 0
                for m, got in outs.items():
                    for g, r in zip(got, _reference(dims, p, shards, m)):
                        for a, b in zip(g, r):
                            self.assertAlmostEqual(a, b, places=12)
                if dims.per_machine:
                    self.assertNotEqual(outs["allegro"], outs["largo"])
                else:
                    self.assertEqual(outs["allegro"], outs["largo"])
            finally:
                w.close()

    def test_the_default_estimate_is_an_input(self) -> None:
        # the same shard with another default's estimate gets another answer (the model learns its
        # correction on top of it); the inputs are log1p of the four values
        p = _params(TINY, 1)
        write_weights(self.path, TINY, p, written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        try:
            a = w.raw_outputs([(["lake", "build"], None, 0.0, D)], "mac1")
            b = w.raw_outputs([(["lake", "build"], None, 0.0, (6.0, 9.0, 4.0, 300.0))], "mac1")
            self.assertNotEqual(a, b)
            self.assertEqual(b, _reference(TINY, p, [(["lake", "build"], None, 0.0, (6.0, 9.0, 4.0, 300.0))], "mac1"))
            self.assertEqual(default_inputs((1.0, 0.0, -2.0, math.e - 1.0)), [math.log1p(1.0), 0.0, 0.0, 1.0])
            with self.assertRaises(ValueError):
                default_inputs((1.0, 2.0, 3.0))
        finally:
            w.close()

    def test_key_profile(self) -> None:
        self.assertEqual(key_profile("profile:lean-build|lake build"), "lean-build")
        self.assertIsNone(key_profile("verex|lake build"))


class TestModelPredictorSwitch(unittest.TestCase):
    def setUp(self) -> None:
        self._td = tempfile.TemporaryDirectory()
        self.path = Path(self._td.name) / "queue-qm-weights.bin"
        self.logged: list[str] = []
        self.sw = PredictorSwitch(QueueConfig(name="qm", predictor="model", predictor_max_age_s=3600.0),
                                  self.path, self.logged.append)
        self.hist = History([])

    def tearDown(self) -> None:
        self.sw.close()
        self._td.cleanup()

    def test_default_applies_without_valid_weights_logged_once_per_reason(self) -> None:
        for t in range(3):
            self.assertIsInstance(self.sw.predictor(self.hist, NOW + t), DefaultPredictor)
        self.assertEqual(len(self.logged), 1)
        self.assertIn("weights absent", self.logged[-1])

        write_weights(self.path, TINY, _params(TINY, 4), written_at=NOW, steps=3)
        pred = self.sw.predictor(self.hist, NOW + 10)
        self.assertIsInstance(pred, ModelPredictor)
        self.assertIn("model applies", self.logged[-1])
        spec = {"key_exact": "profile:lean|lake build", "key_family": "profile:lean", "expected_s": 60.0, "cores": 2,
                "profile": "lean"}
        needs = pred.need([ShardQuery(spec, ("lake", "build"), 30.0), ShardQuery(spec, ("lake", "env"), 0.0)], "mac1")
        d = default_estimate(self.hist, spec)  # the default's estimate from the history is an input
        want = pred.weights.predict([(("lake", "build"), "lean", 30.0, d), (("lake", "env"), "lean", 0.0, d)], "mac1")
        self.assertEqual([tuple(vars(n).values()) for n in needs], want)
        self.assertIn("model: weights v4 machine-generic, 8x3 tokens, hidden 5", self.sw.status(NOW + 10))
        # a shard is known by its tokens and declared profile, not by its history key
        plain = [ShardQuery({"key_exact": key, "key_family": key, "expected_s": 60.0, "cores": 2}, ("lake", "build"), 30.0)
                 for key in ("verex|lake build", "other|lake build --x")]
        self.assertEqual(pred.need(plain[:1], "mac1"), pred.need(plain[1:], "mac1"))
        self.assertNotEqual(pred.need([ShardQuery({**plain[0].spec, "profile": "lean"}, ("lake", "build"), 30.0)], "mac1"),
                            pred.need(plain[:1], "mac1"))

        # stale: the default applies again, logged once
        for t in range(2):
            self.assertIsInstance(self.sw.predictor(self.hist, NOW + 3601 + t), DefaultPredictor)
        self.assertIn("weights stale", self.logged[-1])
        self.assertEqual(len(self.logged), 3)

        # a new file from the trainer is picked up; then a bad checksum falls back
        write_weights(self.path, TINY, _params(TINY, 5), written_at=NOW + 3600, steps=4)
        self.assertIsInstance(self.sw.predictor(self.hist, NOW + 3602), ModelPredictor)
        raw = bytearray(self.path.read_bytes())
        raw[-1] ^= 0xFF
        spoiled = self.path.with_name("spoiled")
        spoiled.write_bytes(bytes(raw))
        os.replace(spoiled, self.path)  # a new file, as the trainer writes them
        self.assertIsInstance(self.sw.predictor(self.hist, NOW + 3603), DefaultPredictor)
        self.assertIn("weights invalid: bad checksum", self.logged[-1])
        self.assertEqual(len(self.logged), 5)
        self.assertIn("default applies (weights invalid: bad checksum)", self.sw.status(NOW + 3603))

    def test_weights_trained_the_other_way_are_invalid(self) -> None:
        per_machine = Dims(**{**TINY.__dict__, "per_machine": True})
        write_weights(self.path, per_machine, _params(per_machine, 7), written_at=NOW, steps=3)
        for t in range(2):
            self.assertIsInstance(self.sw.predictor(self.hist, NOW + t), DefaultPredictor)
        self.assertEqual(self.logged, ["queue qm: predictor model: default applies (weights invalid: trained per machine, "
                                       "the queue predicts machine-generic)"])
        sw = PredictorSwitch(QueueConfig(name="qm", predictor="model", predictor_per_machine=True), self.path, self.logged.append)
        try:
            self.assertIsInstance(sw.predictor(self.hist, NOW), ModelPredictor)
            self.assertIn("v4 per machine", sw.status(NOW))
        finally:
            sw.close()


    def test_weights_from_before_the_default_input_are_invalid_until_retrained(self) -> None:
        old = self.path.with_name("old")
        write_weights(old, TINY, _params(TINY, 8), written_at=NOW, steps=3)
        raw = bytearray(old.read_bytes())
        raw[8:12] = struct.pack("<I", 3)  # a version 3 header (no default's estimate) as the trainer wrote before
        old.write_bytes(bytes(raw))
        os.replace(old, self.path)
        for t in range(3):
            self.assertIsInstance(self.sw.predictor(self.hist, NOW + t), DefaultPredictor)
            self.assertIsNone(self.sw.shadow_weights(NOW + t))
        self.assertEqual(self.logged, ["queue qm: predictor model: default applies (weights invalid: unknown format version 3)",
                                       "queue qm: shadow predictions not logged (weights invalid: unknown format version 3)"])
        write_weights(self.path, TINY, _params(TINY, 8), written_at=NOW, steps=4)  # the retrain
        self.assertIsInstance(self.sw.predictor(self.hist, NOW + 4), ModelPredictor)


if __name__ == "__main__":
    unittest.main()
