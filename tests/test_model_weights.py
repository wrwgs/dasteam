# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

import math
import os
import random
import struct
import tempfile
import unittest
from pathlib import Path
from dataclasses import replace

from dasteam.config import QueueConfig
from dasteam.queue.model_weights import (
    HEADER_SIZE, MIB, RETIRED_FLAG_WORKLOAD, Dims, ModelWeights, WeightsInvalid, bucket, default_inputs, input_size,
    size_scalars, write_weights,
)
from dasteam.queue.predictor import DefaultPredictor, ModelPredictor, PredictorSwitch, ShardQuery, default_estimate
from dasteam.queue.scheduler import History
from dasteam.queue import model_weights, workload_model
from old_weights import rewrite_as

NOW = 1_000_000.0
TINY = Dims(buckets=8, embed=3, profiles=4, machines=2, machine_dim=2, hidden=5)
D = (1.5, 3.0, 2.0, 40.0)  # a default's estimate: typical and high peak GiB, cores, expected s
S = (3, 5 << 20)  # an input size: files, bytes


def _params(dims: Dims, seed: int) -> list[float]:
    rng = random.Random(seed)
    # float32-exact values so the reference below works on the stored numbers
    return [struct.unpack("<f", struct.pack("<f", rng.uniform(-0.5, 0.5)))[0] for _ in range(dims.param_count)]


def _reference(dims: Dims, p: list[float],
               shards: list[tuple[list[str], str | None, float, tuple[float, ...], tuple[int, int] | None]],
               machine: str, rows: dict[str, int] | None = None) -> list[list[float]]:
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

    sums = [tok_sum(t) for t, _, _, _, _ in shards]
    mb = (rows or {}).get(machine) if dims.per_machine else None
    mvec = [0.0] * dims.machine_dim if mb is None else blocks["machines"][mb * dims.machine_dim:(mb + 1) * dims.machine_dim]
    outs = []
    for i, (_, prof, elapsed, default, size) in enumerate(shards):
        shard = list(sums[i])
        if prof:
            pb = bucket(prof, dims.profiles)
            shard = [shard[k] + blocks["profiles"][pb * e + k] for k in range(e)]
        others = [sums[j] for j in range(len(shards)) if j != i]
        neigh = [sum(o[k] for o in others) / len(others) for k in range(e)] if others else [0.0] * e
        sized = [0.0, 0.0, 1.0] if size is None else [math.log1p(size[0]), math.log1p(size[1] / 2 ** 20), 0.0]
        x = (shard + neigh + [math.log1p(elapsed), math.log1p(len(others))] + [math.log1p(v) for v in default] + sized
             + mvec)
        h = []
        for r in range(dims.hidden):
            z = blocks["b1"][r] + sum(blocks["w1"][r * dims.inputs + c] * x[c] for c in range(dims.inputs))
            h.append(max(0.0, z))
        # memory, CPU and remaining time; the peak: the default's typical and high plus a difference
        outs.append([blocks["b2"][o] + sum(blocks["w2"][o * dims.hidden + c] * h[c] for c in range(dims.hidden))
                     for o in range(6)]
                    + [math.log1p(default[o]) + (blocks["b3"][o] + sum(blocks["w3"][o * dims.hidden + c] * h[c]
                                                                       for c in range(dims.hidden))) for o in range(2)])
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
        self.assertEqual((d.buckets, d.embed, d.hidden, d.outputs, d.inputs), (1024, 16, 48, 8, 45))
        self.assertEqual(dict(d.sections())["tokens"], 16384)
        # about 20,000 as planned (the peak output: 2 x (48 + 1) more; the default's estimate: 4 x 48
        # more; the input size: 3 x 48 more; the peak's differences to the history: 2 x (48 + 1) more)
        self.assertEqual((d.param_count, d.param_count_of(7)), (20170, 20072))
        write_weights(self.path, d, [0.0] * d.param_count, written_at=NOW, steps=0)
        self.assertEqual(self.path.stat().st_size, HEADER_SIZE + 4 * (20170 + 8))  # and the 8 limits

    def test_forward_pass_follows_the_definition(self) -> None:
        p = _params(TINY, 1)
        write_weights(self.path, TINY, p, written_at=NOW, steps=7)
        w = ModelWeights(self.path)
        try:
            self.assertEqual((w.dims, w.steps, w.written_at), (TINY, 7, NOW))
            shards = [(["cargo", "build", "-p", "<N>"], None, 0.0, D, None),
                      (["lake", "build"], "lean", 120.0, (0.5, 0.75, 1.0, 9.0), S),
                      ([], None, 3.0, (2.0, 4.0, 0.25, 60.0), (0, 0))]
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
                for i in range(0, 6, 2):
                    self.assertEqual(row[i:i + 2], (min(vals[i:i + 2]), max(vals[i:i + 2])))
                for a, b in zip(row[6:], sorted(vals[6:])):  # computed from the estimate itself, not its log
                    self.assertAlmostEqual(a, b, places=12)
        finally:
            w.close()

    def test_dimensions_come_from_the_header(self) -> None:
        big = Dims(buckets=2048, embed=8, profiles=16, machines=4, machine_dim=3, hidden=32, q_lo=0.25, q_hi=0.95)
        p = _params(big, 2)
        write_weights(self.path, big, p, written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        try:
            self.assertEqual(w.dims, big)
            shards = [(["a", "b"], None, 5.0, D, S), (["c"], None, 1.0, D, None)]
            got = w.raw_outputs(shards, "m")
            self.assertAlmostEqual(got[1][3], _reference(big, p, shards, "m")[1][3], places=12)
        finally:
            w.close()

    def _corrupt(self, at: int, data: bytes) -> None:
        raw = bytearray(self.path.read_bytes())
        raw[at:at + len(data)] = data
        self.path.write_bytes(bytes(raw))

    def test_invalid_files_are_refused_with_their_reason(self) -> None:
        cases = [
            (lambda: self._corrupt(HEADER_SIZE + 40, b"\x7f\x7f"), "bad checksum"),
            (lambda: self._corrupt(8, struct.pack("<I", 1)), "format version 1 is retired"),
            (lambda: self._corrupt(8, struct.pack("<I", 2)), "format version 2 is retired"),  # before the peak output
            (lambda: self._corrupt(8, struct.pack("<I", 3)), "format version 3 is retired"),  # before the default's input
            (lambda: self._corrupt(8, struct.pack("<I", 4)), "format version 4 is retired"),  # before the input size
            (lambda: self._corrupt(48, struct.pack("<I", 2)), "unknown flags 0x2"),
            (lambda: self._corrupt(48, struct.pack("<I", 4)), "unknown flags 0x4"),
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
        shards = [(["cargo", "build"], None, 10.0, D, S), (["lake", "build"], None, 0.0, D, None)]
        for dims in (TINY, Dims(**{**TINY.__dict__, "per_machine": True})):
            p = _params(dims, 6)  # a machine table of non-zero rows in both
            rows = {"allegro": 1, "largo": 0} if dims.per_machine else {}
            write_weights(self.path, dims, p, written_at=NOW, steps=1, machine_rows=rows)
            w = ModelWeights(self.path)
            try:
                self.assertEqual((w.dims, w.machine_rows), (dims, rows))
                outs = {m: w.raw_outputs(shards, m) for m in ("allegro", "largo", "new")}  # new: no row, zero
                for m, got in outs.items():
                    for g, r in zip(got, _reference(dims, p, shards, m, rows)):
                        for a, b in zip(g, r):
                            self.assertAlmostEqual(a, b, places=12)
                if dims.per_machine:
                    self.assertEqual(len({str(v) for v in outs.values()}), 3)
                else:
                    self.assertEqual(outs["allegro"], outs["largo"])
            finally:
                w.close()

    def test_machine_names_are_checked_and_a_version_6_file_has_none(self) -> None:
        dims = replace(TINY, per_machine=True)
        p = _params(dims, 6)
        for bad in ({"a": 0, "b": 0}, {"a": 2}, {"a": -1}, {"a": [0]}):  # a shared row; rows outside the table of 2; no row
            with self.assertRaisesRegex(ValueError, "bad machine rows"):
                write_weights(self.path, dims, p, written_at=NOW, steps=1, machine_rows=bad)
        write_weights(self.path, dims, p, written_at=NOW, steps=1, machine_rows={"a": 0})
        self._corrupt(self.path.stat().st_size - 2, b"1")  # {"a": 1}: the checksum covers the names
        with self.assertRaisesRegex(WeightsInvalid, "bad checksum"):
            ModelWeights(self.path)
        # version 6: the same file without names, the header's last four bytes zero
        write_weights(self.path, dims, p, written_at=NOW, steps=1)
        kept = rewrite_as(self.path, 6)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.machine_rows, w.params()), (6, {}, kept + [0.0] * 2 * (TINY.hidden + 1)))
        self.assertEqual(kept, p[:len(kept)])
        self.assertEqual(w.machine_vector("a"), (0.0, 0.0))

    # Shards with their default's estimate as `default_estimate` rounds it; the values are ones whose
    # log1p/expm1 round trip is not exact, so an implementation adding in the log scale fails.
    ESTIMATED = [((typical, high, 2.0, 40.0), elapsed)
                 for typical, high in ((0.25, 0.5), (0.61, 1.37), (2.0, 4.0), (7.13, 9.71), (18.0, 33.33), (0.0, 0.0))
                 for elapsed in (0.0, 47.0)]

    def _no_difference(self, dims: Dims, seed: int) -> list[float]:
        n = dims.param_count_of(7)
        return _params(dims, seed)[:n] + [0.0] * (dims.param_count - n)

    def test_without_a_learned_difference_the_peak_is_the_historys_estimate_bit_for_bit(self) -> None:
        self.assertTrue(any(math.expm1(math.log1p(v)) != v for d, _ in self.ESTIMATED for v in d[:2]))
        write_weights(self.path, TINY, self._no_difference(TINY, 3), written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        for d, elapsed in self.ESTIMATED:
            shards = [(["cargo", "build"], "rust", elapsed, d, S), (["lake"], None, 0.0, D, None)]
            self.assertEqual(w.predict(shards, "mac1")[0][6:], d[:2])
            self.assertEqual(w.roll(["cargo", "build"], "rust", [["lake"]], "mac1", d, S)[6:], d[:2])

    def test_a_learned_difference_moves_the_peak_by_itself_and_nothing_else(self) -> None:
        self.assertAlmostEqual(model_weights.from_history(3.0, 0.5), math.expm1(math.log1p(3.0) + 0.5), places=12)
        self.assertEqual(model_weights.from_history(3.0, -50.0), 0.0)
        p = self._no_difference(TINY, 3)
        outs = []
        for lo, hi in ((0.0, 0.0), (0.25, 0.5)):
            write_weights(self.path, TINY, p[:-2] + [lo, hi], written_at=NOW, steps=1)
            w = ModelWeights(self.path)
            outs.append(w.roll(["cargo"], None, [], "mac1", D, None))
            w.close()
        self.assertEqual(outs[0][:6], outs[1][:6])
        self.assertAlmostEqual(math.log1p(outs[1][6]) - math.log1p(D[0]), 0.25, places=12)
        self.assertAlmostEqual(math.log1p(outs[1][7]) - math.log1p(D[1]), 0.5, places=12)

    def test_version_7_weights_keep_every_output_but_the_peak_which_starts_at_the_history(self) -> None:
        dims = replace(TINY, per_machine=True)
        write_weights(self.path, dims, _params(dims, 5), written_at=NOW, steps=9, machine_rows={"mac1": 1})
        shards = [(["cargo", "build"], "rust", 12.0, D, S), (["lake"], None, 0.0, (0.61, 1.37, 1.0, 9.0), None)]
        new = ModelWeights(self.path)
        predicted, rolled = new.predict(shards, "mac1"), new.roll(["cargo"], None, [["lake"]], "mac1", D, S)
        new.close()
        kept = rewrite_as(self.path, 7)
        old = ModelWeights(self.path)
        self.addCleanup(old.close)
        self.assertEqual((old.version, old.steps, old.machine_rows), (7, 9, {"mac1": 1}))
        self.assertEqual(old.params(), kept + [0.0] * 2 * (dims.hidden + 1))
        for got, want, shard in zip(old.predict(shards, "mac1"), predicted, shards):
            self.assertEqual(got, want[:6] + shard[3][:2])
            self.assertNotEqual(want[6:], shard[3][:2])
        self.assertEqual(old.roll(["cargo"], None, [["lake"]], "mac1", D, S), rolled[:6] + D[:2])

    # --- the trained range -----------------------------------------------------------------

    def test_the_limits_are_written_read_and_a_quantity_is_answered_only_when_both_quantiles_are(self) -> None:
        limits = [struct.unpack("<f", struct.pack("<f", v))[0] for v in (1.0, 1.0, 3.0, 3.0, 5.0, 5.0, 7.0, 7.0)]
        write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1, limits=limits)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.limits), (9, tuple(limits)))
        at = [math.expm1(v) for v in limits]
        self.assertEqual(w.answered(at), (True,) * 8)  # at its limit is within it
        for k in range(8):  # one output out of range: its quantity (the pair 0-1, 2-3, 4-5, 6-7) is no answer
            out = list(at)
            out[k] = math.expm1(limits[k] + 1e-6)
            self.assertEqual(w.answered(out), tuple(i // 2 != k // 2 for i in range(8)), k)
        out = list(at)
        out[1], out[6] = math.expm1(limits[1] + 1), math.expm1(limits[6] + 1)
        self.assertEqual(w.answered(out), (False, False, True, True, True, True, False, False))
        self.assertEqual(w.answered([0.0] * 8), (True,) * 8)
        with self.assertRaises(ValueError):
            w.answered([0.0] * 7)

    def test_a_limit_is_stored_rounded_up_to_float32(self) -> None:
        for v in (3.822207701105782, 7.946390715152625, 0.1, 1e-9, 0.0, 12.0):
            up = model_weights.float32_up(v)
            self.assertGreaterEqual(up, v)
            self.assertEqual(struct.unpack("<f", struct.pack("<f", up))[0], up)
            self.assertLess(up - v, abs(v) * 2e-7 + 1e-45)
        self.assertEqual(model_weights.float32_up(math.inf), math.inf)
        write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1, limits=[3.822207701105782] * 8)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertTrue(all(m >= 3.822207701105782 for m in w.limits or ()))

    def _same_but_the_range(self, old: bytes, new: bytes, version: int) -> None:
        """`new` is `old` with the header's version, payload length and checksum changed and the limits
        added or replaced: the parameters and the machine names are the same bytes."""
        h = model_weights._HEADER
        f_old, f_new = h.unpack_from(old, 0), h.unpack_from(new, 0)
        n_old = 32 if f_old[1] >= 9 else 0
        self.assertEqual(f_new[1], 9)
        self.assertEqual(f_new[16], f_old[16] - n_old + 32)
        self.assertEqual([x for i, x in enumerate(f_old) if i not in (1, 16, 17)],
                         [x for i, x in enumerate(f_new) if i not in (1, 16, 17)])  # dims, flags, time, steps...
        self.assertEqual(old[HEADER_SIZE:HEADER_SIZE + f_old[16] - n_old], new[HEADER_SIZE:HEADER_SIZE + f_old[16] - n_old])
        self.assertEqual(old[HEADER_SIZE + f_old[16]:], new[HEADER_SIZE + f_new[16]:])

    def test_a_version_8_file_gets_a_range_with_every_other_byte_the_same(self) -> None:
        dims = replace(TINY, per_machine=True)
        write_weights(self.path, dims, _params(dims, 5), written_at=NOW, steps=9, machine_rows={"mac1": 1})
        kept = rewrite_as(self.path, 8)
        old = self.path.read_bytes()
        before = ModelWeights(self.path)
        shards = [(["cargo", "build"], "rust", 12.0, D, S), (["lake"], None, 0.0, D, None)]
        outs = (before.predict(shards, "mac1"), before.roll(["cargo"], None, [["lake"]], "mac1", D, S))
        self.assertEqual((before.version, before.limits), (8, None))
        before.close()
        limits = [0.5, 0.5, 1.5, 1.5, 6.0, 6.0, 2.5, 2.5]
        new = model_weights.with_limits(self.path, limits)
        self._same_but_the_range(old, new, 8)
        self.path.write_bytes(new)
        after = ModelWeights(self.path)
        self.addCleanup(after.close)
        self.assertEqual((after.version, after.steps, after.written_at, after.machine_rows), (9, 9, NOW, {"mac1": 1}))
        self.assertEqual(after.params(), kept)
        self.assertEqual(after.limits, tuple(limits))
        self.assertTrue(all(math.isfinite(m) for m in after.limits or ()))
        self.assertEqual((after.predict(shards, "mac1"), after.roll(["cargo"], None, [["lake"]], "mac1", D, S)), outs)

    def test_a_version_9_files_range_is_replaced_and_older_files_are_refused(self) -> None:
        write_weights(self.path, TINY, _params(TINY, 5), written_at=NOW, steps=9, limits=[1.0] * 8)
        old = self.path.read_bytes()
        new = model_weights.with_limits(self.path, [2.0] * 8)
        self._same_but_the_range(old, new, 9)
        self.path.write_bytes(new)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual(w.limits, (2.0,) * 8)
        for bad in ([1.0] * 7, [-1.0] + [1.0] * 7):
            with self.assertRaises(ValueError):
                model_weights.with_limits(self.path, bad)
        write_weights(self.path, TINY, _params(TINY, 5), written_at=NOW, steps=9)
        rewrite_as(self.path, 7)  # without the peak's differences: not a version 9 file's parameters
        with self.assertRaises(WeightsInvalid):
            model_weights.with_limits(self.path, [1.0] * 8)

    def test_a_file_without_limits_is_unbounded(self) -> None:
        for limits in (None, [math.inf] * 8):
            write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1, limits=limits)
            w = ModelWeights(self.path)
            self.assertEqual(w.limits, model_weights.UNBOUNDED)
            self.assertEqual(w.answered([1e300] * 8), (True,) * 8)
            w.close()
        write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1)
        kept = rewrite_as(self.path, 8)  # a version 8 file: no range
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.version, w.limits, w.params()), (8, None, kept))
        self.assertEqual(w.answered([1e300] * 8), (True,) * 8)

    def test_limits_are_checked_when_written(self) -> None:
        for bad in ([1.0] * 7, [1.0] * 9, [-1.0] + [1.0] * 7, [math.nan] + [1.0] * 7):
            with self.assertRaises(ValueError, msg=bad):
                write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1, limits=bad)

    def test_the_limits_change_no_output_and_follow_a_machine_rename(self) -> None:
        dims = replace(TINY, per_machine=True)
        shards = [(["cargo", "build"], "rust", 12.0, D, S), (["lake"], None, 0.0, D, None)]
        outs = []
        for limits in (None, [0.5] * 8):
            write_weights(self.path, dims, _params(dims, 5), written_at=NOW, steps=2, machine_rows={"mac1": 1},
                          limits=limits)
            w = ModelWeights(self.path)
            outs.append((w.predict(shards, "mac1"), w.roll(["cargo"], None, [], "mac1", D, S)))
            w.close()
        self.assertEqual(outs[0], outs[1])  # the range only says which outputs to believe
        renamed = model_weights.renamed_machine(self.path, "mac1", "mac2")
        assert renamed is not None
        self.path.write_bytes(renamed)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        self.assertEqual((w.machine_rows, w.limits), ({"mac2": 1}, (0.5,) * 8))

    def test_a_command_without_history_is_a_difference_to_the_defaults_fallback(self) -> None:
        # the fallbacks of `History.mem_profile_gib`: 2 and 4 GiB before 20 runs of the queue are
        # known, then the median and the 90th percentile of its recent runs
        write_weights(self.path, TINY, self._no_difference(TINY, 3), written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        self.addCleanup(w.close)
        spec = {"key_exact": "new|cmd", "key_family": "new", "expected_s": 60.0, "cores": 1}
        others = [{"key_exact": f"p|c{i}", "key_family": f"p{i}", "anon_gib": 1.0 + i, "mean_cores": 1.0, "wall_s": 9.0,
                   "exit_code": 0} for i in range(20)]
        switch = PredictorSwitch(QueueConfig(name="qm"), self.path, lambda _line: None)
        for rows, source in (([], "cold-default"), (others, "global-dist")):
            history = History(rows)
            self.assertEqual(history.shard_mem_profile_gib(spec)[2], source)
            want = default_estimate(history, spec)[:2]
            got = ModelPredictor(w, history, switch.calibrator, NOW).roll(spec, ("cmd",), "mac1", [])
            self.assertEqual(got[6:], want)
            if not rows:
                self.assertEqual(want, (2.0, 4.0))

    def test_the_default_estimate_is_an_input(self) -> None:
        # the same shard with another default's estimate gets another answer (the model learns its
        # correction on top of it); the inputs are log1p of the four values
        p = _params(TINY, 1)
        write_weights(self.path, TINY, p, written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        try:
            a = w.raw_outputs([(["lake", "build"], None, 0.0, D, None)], "mac1")
            b = w.raw_outputs([(["lake", "build"], None, 0.0, (6.0, 9.0, 4.0, 300.0), None)], "mac1")
            self.assertNotEqual(a, b)
            self.assertEqual(b, _reference(TINY, p, [(["lake", "build"], None, 0.0, (6.0, 9.0, 4.0, 300.0), None)], "mac1"))
            self.assertEqual(default_inputs((1.0, 0.0, -2.0, math.e - 1.0)), [math.log1p(1.0), 0.0, 0.0, 1.0])
            with self.assertRaises(ValueError):
                default_inputs((1.0, 2.0, 3.0))
        finally:
            w.close()

    def test_the_input_size_is_an_input_with_an_indicator_when_missing(self) -> None:
        # the same shard with another input size gets another answer; without a size the
        # indicator is 1 and both logs 0, which is not the input of a size of 0 files and bytes
        p = _params(TINY, 1)
        write_weights(self.path, TINY, p, written_at=NOW, steps=1)
        w = ModelWeights(self.path)
        try:
            outs = {size: w.raw_outputs([(["lake", "build"], None, 0.0, D, size)], "mac1")[0]
                    for size in (None, (0, 0), S, (300, 2 << 30))}
            self.assertEqual(len({tuple(v) for v in outs.values()}), 4)
            for size, got in outs.items():
                self.assertEqual(got, _reference(TINY, p, [(["lake", "build"], None, 0.0, D, size)], "mac1")[0])
            rolled = {size: w.roll(["lake", "build"], None, [], "mac1", D, size, points=1) for size in (None, S)}
            self.assertNotEqual(rolled[None], rolled[S])
        finally:
            w.close()
        self.assertEqual(size_scalars(None), [0.0, 0.0, 1.0])
        self.assertEqual(size_scalars((0, 0)), [0.0, 0.0, 0.0])
        self.assertEqual(size_scalars((3, 5 * int(MIB))), [math.log1p(3), math.log1p(5), 0.0])
        # an `inputs_size` entry as the spec and the series line carry it
        self.assertEqual(input_size({"files": 3, "bytes": 4096, "unknown": 1}), (3, 4096))
        for bad in (None, {}, {"files": 3}, {"files": "3", "bytes": 1}, {"files": 3, "bytes": -1}, {"files": True, "bytes": 1}):
            self.assertIsNone(input_size(bad))

    def test_version_4_weights_are_refused_not_misread(self) -> None:
        # a file as the version 4 code wrote it (no input size: 6 scalars) is refused by its
        # version; with its version rewritten to the current one it is still refused, by its dimensions
        v4 = Dims(**{**TINY.__dict__, "scalars": 6})
        write_weights(self.path, v4, _params(v4, 3), written_at=NOW, steps=2)
        self._corrupt(8, struct.pack("<I", 4))
        with self.assertRaisesRegex(WeightsInvalid, "format version 4 is retired"):
            ModelWeights(self.path)
        self._corrupt(8, struct.pack("<I", 6))
        with self.assertRaisesRegex(WeightsInvalid, "bad dimensions"):
            ModelWeights(self.path)

    def test_a_file_of_the_old_version_or_with_the_retired_flag_is_refused_with_why(self) -> None:
        write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1)
        self._corrupt(8, struct.pack("<I", 5))
        with self.assertRaisesRegex(WeightsInvalid, r"format version 5 is retired \(version 6: one vocabulary "
                                                    r"for every shard\)"):
            ModelWeights(self.path)
        write_weights(self.path, TINY, _params(TINY, 3), written_at=NOW, steps=1)
        self._corrupt(48, struct.pack("<I", RETIRED_FLAG_WORKLOAD))
        with self.assertRaisesRegex(WeightsInvalid, "flag 0x8 of the separate workload model is retired "
                                                    r"\(one model serves every shard\)"):
            ModelWeights(self.path)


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
        want = pred.weights.predict([(("lake", "build"), "lean", 30.0, d, None), (("lake", "env"), "lean", 0.0, d, None)],
                                    "mac1")
        self.assertEqual([tuple(vars(n).values()) for n in needs], want)
        # the input size the spec carries from its submit is an input
        sized = {**spec, "inputs_size": {"files": 3, "bytes": 5 << 20, "unknown": 0}}
        self.assertEqual([tuple(vars(n).values()) for n in pred.need([ShardQuery(sized, ("lake", "build"), 30.0)], "mac1")],
                         pred.weights.predict([(("lake", "build"), "lean", 30.0, d, S)], "mac1"))
        self.assertNotEqual(pred.need([ShardQuery(sized, ("lake", "build"), 30.0)], "mac1"), needs[:1])
        self.assertIn("model: weights v9 machine-generic, 8x3 tokens, hidden 5", self.sw.status(NOW + 10))
        # a shard is known by its tokens and declared profile (as its family names it), not by its history key
        plain = [ShardQuery({"key_exact": key, "key_family": key, "expected_s": 60.0, "cores": 2}, ("lake", "build"), 30.0)
                 for key in ("verex|lake build", "other|lake build --x")]
        self.assertEqual(pred.need(plain[:1], "mac1"), pred.need(plain[1:], "mac1"))
        profiled = {**plain[0].spec, "key_exact": "profile:lean|lake build", "key_family": "profile:lean",
                    "profile": "lean"}
        self.assertNotEqual(pred.need([ShardQuery(profiled, ("lake", "build"), 30.0)], "mac1"),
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

    def test_the_defaults_input_is_its_own_estimate_on_the_memory_key(self) -> None:
        # two tagged shards of one workload and different commands: with workload identity their
        # memory history is the workload's, their CPU and time history their command's; the
        # model's input is that one estimate of the default, not a second, workload-keyed one
        left = {"key_exact": "profile:route|cmd /first/output", "key_family": "profile:route",
                "key_workload": "workload:v1:ordered", "profile": "route",
                "workload": {"items": ["fixture"]}, "cores": 1, "expected_s": 30}
        right = {**left, "key_exact": "profile:route|cmd /second/output"}
        history_rows = [{"key_exact": spec["key_exact"], "key_family": "profile:route",
                         "key_workload": spec["key_workload"], "anon_gib": memory,
                         "mean_cores": cores, "wall_s": duration, "exit_code": 0}
                        for spec, memory, cores, duration in ((left, 2, 1, 12), (right, 18, 7, 220))]
        legacy = History(history_rows, QueueConfig(max_shard_mem_cap_gib=4))
        hist = History(history_rows, QueueConfig(workload_identity=True, max_shard_mem_cap_gib=4))
        self.assertEqual(legacy.memory_key(left), left["key_exact"])
        self.assertEqual(hist.memory_key(left), left["key_workload"])
        self.assertEqual(default_estimate(hist, left), (10.0, 22.5, 1.0, 12.0))
        self.assertEqual(default_estimate(hist, right), (10.0, 22.5, 7.0, 220.0))
        self.assertNotEqual(default_estimate(legacy, left)[:2], default_estimate(hist, left)[:2])
        write_weights(self.path, TINY, _params(TINY, 9), written_at=NOW, steps=1)
        weights = ModelWeights(self.path)
        self.addCleanup(weights.close)
        model = ModelPredictor(weights, hist, self.sw.calibrator, NOW)
        tokens = workload_model.model_tokens(left)
        self.assertEqual(tokens, workload_model.model_tokens(right))
        self.assertEqual(model.roll(left, tokens, "worker", [("neighbour",)]),
                         weights.roll(tokens, "route", [("neighbour",)], "worker", default_estimate(hist, left), None))
        self.assertNotEqual(model.roll(left, tokens, "worker", [("neighbour",)]),
                            model.roll(right, tokens, "worker", [("neighbour",)]))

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
            self.assertIn("v9 per machine", sw.status(NOW))
        finally:
            sw.close()


    def test_weights_from_before_the_input_size_are_invalid_until_retrained(self) -> None:
        old = self.path.with_name("old")
        v4 = Dims(**{**TINY.__dict__, "scalars": 6})
        write_weights(old, v4, _params(v4, 8), written_at=NOW, steps=3)
        raw = bytearray(old.read_bytes())
        raw[8:12] = struct.pack("<I", 4)  # a version 4 file (no input size) as the trainer wrote before
        old.write_bytes(bytes(raw))
        os.replace(old, self.path)
        for t in range(3):
            self.assertIsInstance(self.sw.predictor(self.hist, NOW + t), DefaultPredictor)
            self.assertIsNone(self.sw.outcome_weights(NOW + t))
        self.assertEqual(self.logged, ["queue qm: predictor model: default applies (weights invalid: format version 4 is retired (version 6: one vocabulary for every shard))",
                                       "queue qm: model predictions not logged (weights invalid: format version 4 is retired (version 6: one vocabulary for every shard))"])
        write_weights(self.path, TINY, _params(TINY, 8), written_at=NOW, steps=4)  # the retrain
        self.assertIsInstance(self.sw.predictor(self.hist, NOW + 4), ModelPredictor)


if __name__ == "__main__":
    unittest.main()
