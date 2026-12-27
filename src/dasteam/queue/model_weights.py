# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The learned shard model's weights file and its forward pass in plain Python (stdlib only).

The model (see the queue model plan): `f(shard, elapsed, machine, neighbours)` gives two
quantiles each of a shard's memory (GiB), CPU (cores) and remaining time (s) over the next
interval of its run, and of the peak memory (GiB) over the rest of its run: what admission
plans with.

Inputs, for each shard of a set running together on one machine:
- shard vector: the sum of the learned vectors of its model tokens (`workload_model.shard_tokens`:
  a tagged shard's workload tokens, any other's `legacy:` command tokens; each token hashed into
  one of `buckets`, a quantity's value token weighted by its value, `token_terms`), plus the
  vector of its declared profile (hashed into `profiles`), if any;
- neighbour vector: the mean of the other shards' token sums (zero when it runs alone);
- scalars: `log1p(elapsed_s)`, `log1p(number of neighbours)`, and the default predictor's
  estimate at the shard's start (`default_inputs`: `log1p` of its typical and high peak memory,
  cores and expected seconds, from the history of the runs finished before the start, as the
  dispatcher's `start` event records it), so the model learns its correction on top of it,
  and the size of the shard's named inputs taken at its submit (`size_scalars`: `log1p` of how
  many it names and of their MiB, and an indicator that is 1 for a shard without a size, which
  names no inputs or was recorded before sizes were taken, with both logs 0);
- machine vector: the learned vector of the machine for a model trained per machine (header flag
  `FLAG_PER_MACHINE`): the row of the machine table the file's name table assigns to it, zero for
  a machine without a row; a machine-generic model, the default, gives every machine the same
  vector, zero. So a machine-generic model read per machine gives the same outputs until a row
  is trained.
These (`2 * embed + scalars + machine_dim` values) pass one hidden layer (`hidden`, ReLU) to
`outputs` = 8 values: `log1p` of (memory, CPU, remaining time, peak memory over the remaining
run), each at quantile `q_lo` and `q_hi`. Quantiles commute with the monotone `log1p`, so the
outputs are the quantiles.

The peak memory the model answers is a difference to the history's estimate: `PEAK_DIFFS` = 2
further values of the same hidden layer, added in `log1p` units to the default's typical and to
its high peak (`from_history`), so a model that has learned no difference answers exactly the
history's estimate. The last two of the 8 outputs, the peak predicted without that estimate, are
still trained, as before version 8, but not answered: the hidden layer learns from the 8 outputs
alone, so memory, CPU and remaining time do not depend on the differences (`train.model`).

File (little-endian): a `HEADER_SIZE`-byte header (magic, format version, the dimensions,
flags (`FLAG_PER_MACHINE`), quantile levels, when written, training steps, length of the
parameters, SHA-256 of all after the header, length of the machine names), then
the parameters as float32 in this order: token table `buckets x embed`, profile table
`profiles x embed`, machine table `machines x machine_dim` (unused, zero, in a machine-generic
model), `w1` (`hidden x inputs`, row per
hidden unit), `b1`, `w2` (`outputs x hidden`), `b2`, the differences' `w3` (`PEAK_DIFFS x
hidden`) and `b3`, from version 9 the `limits` (`OUTPUTS` float32); then the machine names, a JSON object
`{name: row of the machine table}`, absent when no machine has a row. The dimensions are read from the header,
so a resized model is a new file, not a code change. Format version 2 added the flags, version
3 the peak output, version 4 the default's estimate as input, version 5 the input size as input
(`SCALARS` 6 to 9), version 6 one vocabulary for every shard (`workload_model.shard_tokens`: a
tagged shard's workload tokens, a quantity's weighted by its value, else `legacy:` command
tokens) and retired the separate workload model's flag (`RETIRED_FLAG_WORKLOAD`); a file of
another version, or with that flag, is refused with the reason before any dimension is read
from it, so a version 5 file is never read with version 6 tokens, and the default applies
until the trainer writes a new one. Version 7 added the machine names; a version 6 file, the same
without them, is read as one in which no machine has a row. Version 8 added the differences `w3`
and `b3`; an older file, the same without them, is read with zero ones: its memory, CPU and
remaining time are unchanged, its peak is the history's estimate. Version 9 added the trained range:
after the parameters, one float32 per output, the largest `log1p` target the trainer fitted that output
to (`limits`; infinity: unbounded). An output above its maximum is outside what the model was fitted
to and is not an answer (`ModelWeights.answered`): the caller plans that figure from the history, then
the default, as when there is no model. A version 8 file has no range and reads as unbounded. Readers
map the file read-only; the trainer, its one writer, replaces it whole (`write_weights`: write, fsync,
rename).
"""

from __future__ import annotations

import hashlib
import json
import math
import mmap
import os
import struct
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping, Sequence

from .workload_model import token_terms

MAGIC = b"DQMODELW"
FORMAT_VERSION = 9
OLDEST_VERSION = 6  # the oldest version read: without the machine names and the differences
DIFFS_VERSION = 8  # the first version with the differences (`PEAK_DIFFS`)
LIMITS_VERSION = 9  # the first version with the trained range (`ModelWeights.limits`)
HEADER_SIZE = 128
# magic, version, header size, buckets, embed, profiles, machines, machine_dim, scalars, hidden,
# outputs, flags, q_lo, q_hi, written_at, steps, length of the parameters, SHA-256 of all after the
# header, length of the machine names (0 in a version 6 file, whose header ended before it)
_HEADER = struct.Struct("<8sIIIIIIIIIIIdddQQ32sI")
FLAG_PER_MACHINE = 1  # trained with a vector per machine (else one shared, zero, vector)
# The flag of the separate workload model's weights (format version 5), retired with it: one
# model and one vocabulary serve every shard. A file with it set is invalid.
RETIRED_FLAG_WORKLOAD = 8
DEFAULT_INPUTS = 4  # the default's estimate: typical peak GiB, high peak GiB, cores, expected s
SIZE_SCALARS = 3  # the input size (`size_scalars`): log1p(files), log1p(MiB), missing-size indicator
# The scalar inputs: log1p(elapsed_s), log1p(neighbours), the default's estimate (`default_inputs`)
# and the input size (`size_scalars`).
SCALARS = 2 + DEFAULT_INPUTS + SIZE_SCALARS
MIB = float(1 << 20)
OUTPUTS = 8  # (memory, CPU, remaining time, peak over the remaining run) x (q_lo, q_hi)
PEAK = 6  # the index of the peak in the outputs and in a prediction: typical, then high
PEAK_DIFFS = 2  # the peak's learned differences to the default's typical and high peak (`default_inputs`' first two)


# The size of a shard's named inputs taken at its submit: (files, bytes) (`input_size`); None
# without one.
InputSize = tuple[int, int] | None

# A shard of a set asked about: its model tokens, its declared profile or None, the seconds it
# has run, the default predictor's estimate at its start (`default_inputs`) and its input size
# (`size_scalars`).
Shard = tuple[Sequence[str], str | None, float, Sequence[float], InputSize]


class WeightsInvalid(Exception):
    """A weights file that cannot be used; the message is the reason."""


@dataclass(frozen=True)
class Dims:
    """The model's dimensions and quantile levels, as the header stores them."""

    buckets: int = 1024
    embed: int = 16
    profiles: int = 64
    machines: int = 16
    machine_dim: int = 4
    scalars: int = SCALARS
    hidden: int = 48
    outputs: int = OUTPUTS
    q_lo: float = 0.5
    q_hi: float = 0.9
    per_machine: bool = False  # a vector per machine (`FLAG_PER_MACHINE`); else zero for every machine

    @property
    def flags(self) -> int:
        return FLAG_PER_MACHINE if self.per_machine else 0

    @property
    def inputs(self) -> int:
        return 2 * self.embed + self.scalars + self.machine_dim

    def sections(self, version: int = FORMAT_VERSION) -> list[tuple[str, int]]:
        """(name, number of float32 values) of each parameter block, in file order, in a file of
        format `version`."""
        blocks = [
            ("tokens", self.buckets * self.embed),
            ("profiles", self.profiles * self.embed),
            ("machines", self.machines * self.machine_dim),
            ("w1", self.hidden * self.inputs),
            ("b1", self.hidden),
            ("w2", self.outputs * self.hidden),
            ("b2", self.outputs),
        ]
        if version >= DIFFS_VERSION:
            blocks += [("w3", PEAK_DIFFS * self.hidden), ("b3", PEAK_DIFFS)]
        return blocks

    @property
    def param_count(self) -> int:
        return self.param_count_of(FORMAT_VERSION)

    def param_count_of(self, version: int) -> int:
        return sum(n for _, n in self.sections(version))


def bucket(name: str, n: int) -> int:
    """The bucket of a token or profile name among `n` (stable across processes)."""
    return zlib.crc32(name.encode("utf-8", "surrogatepass")) % n


def default_inputs(default: Sequence[float]) -> list[float]:
    """The model's inputs for the default predictor's estimate at a shard's start, (typical peak
    GiB, high peak GiB, cores, expected s) rounded as the dispatcher's `start` event records it
    (`predictor.default_estimate`): `log1p` of each (a negative value as 0)."""
    if len(default) != DEFAULT_INPUTS:
        raise ValueError(f"the default's estimate has {DEFAULT_INPUTS} values, not {len(default)}")
    return [math.log1p(max(0.0, float(v))) for v in default]


def from_history(estimate: float, diff: float) -> float:
    """The value (GiB) `diff` above the history's `estimate` in `log1p` units, at least 0:
    `expm1(log1p(estimate) + diff)`, written so that a zero difference gives `estimate` bit for bit."""
    base = max(0.0, float(estimate))
    return max(0.0, base + (1.0 + base) * math.expm1(diff))


def input_size(raw: Any) -> InputSize:
    """The (files, bytes) of an `inputs_size` entry as a shard's spec and its series line carry it
    (`manifest.inputs_size`), None when absent or when either is not a count."""
    if not isinstance(raw, Mapping):
        return None
    files, nbytes = raw.get("files"), raw.get("bytes")
    if not all(isinstance(v, int) and not isinstance(v, bool) and v >= 0 for v in (files, nbytes)):
        return None
    return (files, nbytes)


def size_scalars(size: InputSize) -> list[float]:
    """The model's inputs for a shard's input size (`InputSize`): `log1p` of the number of named
    inputs and of their MiB, and a missing-size indicator, 0 with a size; without one (no named
    inputs, or a run recorded before sizes were taken) the indicator is 1 and both logs 0."""
    if size is None:
        return [0.0, 0.0, 1.0]
    files, nbytes = size
    return [math.log1p(max(0, files)), math.log1p(max(0, nbytes) / MIB), 0.0]


UNBOUNDED = (math.inf,) * OUTPUTS  # the limits of a model without a trained range


def float32_up(v: float) -> float:
    """The least float32 value that is at least `v` (a limit is stored in float32 and must not be
    rounded below the target it holds)."""
    f = struct.unpack("<f", struct.pack("<f", v))[0]
    if f >= v or math.isnan(f):
        return f
    bits = struct.unpack("<I", struct.pack("<f", f))[0]
    return struct.unpack("<f", struct.pack("<I", bits + 1 if f >= 0.0 else bits - 1))[0]


def _limits_bytes(limits: Sequence[float]) -> bytes:
    """`limits` as the file holds them, each rounded up to float32 (`float32_up`); ValueError unless
    there are `OUTPUTS` values, none below 0 (also refuses NaN)."""
    if len(limits) != OUTPUTS or not all(v >= 0.0 for v in limits):
        raise ValueError(f"limits {tuple(limits)}: need {OUTPUTS} values, none below 0")
    return struct.pack(f"<{OUTPUTS}f", *(float32_up(float(v)) for v in limits))


def replace_weights(path: Path, data: bytes) -> None:
    """Replace the weights file at `path` whole with `data`: written to a temporary file beside it,
    synced, and renamed over it, so a reader sees the old file or the new, never a part."""
    path = Path(path)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with open(tmp, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    dir_fd = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    finally:
        os.close(dir_fd)


def write_weights(path: Path, dims: Dims, params: Sequence[float], *, written_at: float, steps: int,
                  machine_rows: Mapping[str, int] | None = None, limits: Sequence[float] | None = None) -> None:
    """Replace the weights file at `path` whole: header, `params` (all blocks, in file order),
    the `limits` (per output the largest `log1p` target it was fitted to; None: unbounded) and
    `machine_rows` (machine name -> its row of the machine table), written to a temporary file
    beside it, synced, and renamed over it."""
    if len(params) != dims.param_count:
        raise ValueError(f"{len(params)} parameters for dimensions needing {dims.param_count}")
    limit_bytes = _limits_bytes(UNBOUNDED if limits is None else limits)
    names = json.dumps(dict(machine_rows), sort_keys=True).encode() if machine_rows else b""
    if names and _machine_rows(names, dims.machines) is None:
        raise ValueError(f"bad machine rows {machine_rows} for a table of {dims.machines}")
    payload = struct.pack(f"<{len(params)}f", *params) + limit_bytes
    header = _HEADER.pack(MAGIC, FORMAT_VERSION, HEADER_SIZE, dims.buckets, dims.embed, dims.profiles,
                          dims.machines, dims.machine_dim, dims.scalars, dims.hidden, dims.outputs, dims.flags,
                          dims.q_lo, dims.q_hi, float(written_at), int(steps), len(payload),
                          hashlib.sha256(payload + names).digest(), len(names))
    replace_weights(path, header.ljust(HEADER_SIZE, b"\0") + payload + names)


def with_limits(path: Path, limits: Sequence[float]) -> bytes:
    """The bytes of the weights file at `path` as a version 9 file holding `limits`, everything else
    byte for byte the same: the header (its version, the length of the parameters and the checksum
    changed), the parameters, the machine names; so the model answers exactly as before and a
    range is added to it (`queue train-range`). A file of version 9 has its limits replaced. Raises
    WeightsInvalid for a file that is not valid weights or is older than version 8 (which lacks the
    peak's differences, so its parameters are not a version 9 file's), and ValueError for bad limits."""
    new = _limits_bytes(limits)
    w = ModelWeights(path)
    try:
        version = w.version
    finally:
        w.close()
    if version < DIFFS_VERSION:
        raise WeightsInvalid(f"format version {version} has no peak differences: it cannot be given a range")
    raw = Path(path).read_bytes()
    fields = list(_HEADER.unpack_from(raw, 0))
    n_old = OUTPUTS if version >= LIMITS_VERSION else 0
    params = raw[HEADER_SIZE:HEADER_SIZE + fields[16] - 4 * n_old]
    names = raw[HEADER_SIZE + fields[16]:]
    payload = params + new
    fields[1], fields[16], fields[17] = LIMITS_VERSION, len(payload), hashlib.sha256(payload + names).digest()
    return _HEADER.pack(*fields).ljust(HEADER_SIZE, b"\0") + payload + names


def renamed_machine(path: Path, old: str, new: str) -> bytes | None:
    """The bytes of the weights file at `path` with machine `old`'s row of the machine table given
    to `new` (the row follows the machine; `dasteam rename-machine`), the network unchanged; None
    when `old` has no row. Raises WeightsInvalid for a file that is not valid weights, and
    ValueError when `new` already has a row."""
    w = ModelWeights(path)
    try:
        rows = dict(w.machine_rows)
    finally:
        w.close()
    if old not in rows:
        return None
    if new in rows:
        raise ValueError(f"machine {new!r} already has row {rows[new]} of the weights' machine table")
    rows[new] = rows.pop(old)
    raw = Path(path).read_bytes()
    fields = list(_HEADER.unpack_from(raw, 0))
    payload = raw[HEADER_SIZE:HEADER_SIZE + fields[16]]
    names = json.dumps(rows, sort_keys=True).encode()
    fields[17] = hashlib.sha256(payload + names).digest()
    fields[18] = len(names)
    return _HEADER.pack(*fields).ljust(HEADER_SIZE, b"\0") + payload + names


def _machine_rows(raw: bytes, machines: int) -> dict[str, int] | None:
    """The machine names of a weights file (`{name: row}`), None unless each has a row of its own
    in a table of `machines`."""
    try:
        rows = json.loads(raw)
    except ValueError:
        return None
    if (not isinstance(rows, dict) or not all(type(r) is int and 0 <= r < machines for r in rows.values())
            or len(set(rows.values())) != len(rows)):
        return None
    return rows


class ModelWeights:
    """A valid weights file, mapped read-only: the network blocks read into lists once, the
    token, profile and machine rows read from the map when a forward pass needs them."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path)
        with open(self.path, "rb") as f:
            size = os.fstat(f.fileno()).st_size
            if size < HEADER_SIZE:
                raise WeightsInvalid(f"short file ({size} bytes)")
            self._map = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
        try:
            self._parse(size)
        except BaseException:
            self._map.close()
            raise

    def _parse(self, size: int) -> None:
        (magic, version, header_size, buckets, embed, profiles, machines, machine_dim, scalars, hidden,
         outputs, flags, q_lo, q_hi, written_at, steps, payload_len, digest, names_len) = _HEADER.unpack_from(self._map, 0)
        if magic != MAGIC:
            raise WeightsInvalid("not a weights file")
        if version < OLDEST_VERSION:
            raise WeightsInvalid(f"format version {version} is retired (version {OLDEST_VERSION}: one vocabulary "
                                 "for every shard)")
        if version > FORMAT_VERSION:
            raise WeightsInvalid(f"unknown format version {version}")
        if flags & RETIRED_FLAG_WORKLOAD:
            raise WeightsInvalid(f"flag {RETIRED_FLAG_WORKLOAD:#x} of the separate workload model is retired "
                                 "(one model serves every shard)")
        dims = Dims(buckets=buckets, embed=embed, profiles=profiles, machines=machines, machine_dim=machine_dim,
                    scalars=scalars, hidden=hidden, outputs=outputs, q_lo=q_lo, q_hi=q_hi,
                    per_machine=bool(flags & FLAG_PER_MACHINE))
        if flags & ~FLAG_PER_MACHINE:
            raise WeightsInvalid(f"unknown flags {flags:#x}")
        if (header_size != HEADER_SIZE or scalars != SCALARS or outputs != OUTPUTS
                or min(buckets, embed, profiles, machines, machine_dim, hidden) < 1):
            raise WeightsInvalid(f"bad dimensions {dims}")
        count = dims.param_count_of(version)
        n_limits = OUTPUTS if version >= LIMITS_VERSION else 0
        if payload_len != 4 * (count + n_limits) or size != HEADER_SIZE + payload_len + names_len:
            raise WeightsInvalid(f"payload of {size - HEADER_SIZE} bytes does not fit dimensions {dims}")
        if hashlib.sha256(self._map[HEADER_SIZE:]).digest() != digest:
            raise WeightsInvalid("bad checksum")
        rows = _machine_rows(self._map[HEADER_SIZE + payload_len:], machines) if names_len else {}
        if rows is None:
            raise WeightsInvalid("bad machine names")
        self.dims = dims
        self.version = int(version)
        self._count = count  # parameters in the file
        # Per output the largest `log1p` the trainer fitted it to (infinity: no bound); None in a file
        # before `LIMITS_VERSION`, which has no range.
        self.limits: tuple[float, ...] | None = (
            struct.unpack_from(f"<{OUTPUTS}f", self._map, HEADER_SIZE + 4 * count) if n_limits else None)
        self.machine_rows = rows  # machine name -> its row of the machine table
        self.written_at = float(written_at)
        self.steps = int(steps)
        offsets: dict[str, int] = {}
        off = HEADER_SIZE
        for name, n in dims.sections(version):
            offsets[name] = off
            off += 4 * n
        self._tok_off, self._prof_off, self._mach_off = offsets["tokens"], offsets["profiles"], offsets["machines"]
        self._row = struct.Struct(f"<{embed}f")
        self._mrow = struct.Struct(f"<{machine_dim}f")

        def block(name: str, rows: int, cols: int) -> list[tuple[float, ...]]:
            flat = struct.unpack_from(f"<{rows * cols}f", self._map, offsets[name])
            return [flat[r * cols:(r + 1) * cols] for r in range(rows)]

        self.w1 = block("w1", hidden, dims.inputs)
        self.b1 = block("b1", 1, hidden)[0]
        self.w2 = block("w2", outputs, hidden)
        self.b2 = block("b2", 1, outputs)[0]
        if version >= DIFFS_VERSION:
            self.w3, self.b3 = block("w3", PEAK_DIFFS, hidden), block("b3", 1, PEAK_DIFFS)[0]
        else:
            self.w3, self.b3 = [(0.0,) * hidden] * PEAK_DIFFS, (0.0,) * PEAK_DIFFS

    def close(self) -> None:
        self._map.close()

    def params(self) -> list[float]:
        """All parameters, in the current version's file order: of an older file, its own and
        zero differences."""
        own = struct.unpack_from(f"<{self._count}f", self._map, HEADER_SIZE)
        return [*own, *[0.0] * (self.dims.param_count - self._count)]

    def token_sum(self, tokens: Sequence[str]) -> list[float]:
        acc = [0.0] * self.dims.embed
        for tok, weight in token_terms(tokens):
            row = self._row.unpack_from(self._map, self._tok_off + 4 * self.dims.embed * bucket(tok, self.dims.buckets))
            for k in range(self.dims.embed):
                acc[k] += row[k] * weight
        return acc

    def answered(self, outputs: Sequence[float]) -> tuple[bool, ...]:
        """Whether each of the 8 `outputs` (a roll's or a prediction's values, in their units) is an
        answer. A quantity is answered only when both its quantiles are within the range they were
        fitted to (`limits`; `log1p` at most the maximum): with the high quantile of a quantity beyond
        anything the model has seen (4,989,948 cores), the median of the same quantity is no answer
        either. The quantities are the pairs (0, 1) memory, (2, 3) CPU, (4, 5) remaining time and
        (6, 7) peak memory, and both outputs of a pair give the same answer. One above its maximum is
        no answer however near the maximum it is: the caller takes what it takes where there is no
        model. All are answers without a range (a file before `LIMITS_VERSION`, or an unbounded one)."""
        if len(outputs) != OUTPUTS:
            raise ValueError(f"{len(outputs)} outputs, not {OUTPUTS}")
        if self.limits is None:
            return (True,) * OUTPUTS
        within = [math.log1p(max(0.0, float(v))) <= m for v, m in zip(outputs, self.limits)]
        return tuple(within[i - i % 2] and within[i - i % 2 + 1] for i in range(OUTPUTS))

    def machine_vector(self, machine: str) -> tuple[float, ...]:
        """The machine's input vector: its learned row per machine, zero for a machine without a row
        and in a machine-generic model."""
        d = self.dims
        row = self.machine_rows.get(machine) if d.per_machine else None
        if row is None:
            return (0.0,) * d.machine_dim
        return self._mrow.unpack_from(self._map, self._mach_off + 4 * d.machine_dim * row)

    def _answered(self, h: Sequence[float]) -> list[float]:
        """The outputs answered as the network gives them (log1p scale), of the hidden layer `h`:
        memory, CPU and remaining time."""
        return [b + sum(w * v for w, v in zip(row, h)) for row, b in zip(self.w2[:PEAK], self.b2)]

    def _diffs(self, h: Sequence[float]) -> list[float]:
        """The peak's differences (typical, high) to the history's estimate, of the hidden layer `h`."""
        return [b + sum(w * v for w, v in zip(row, h)) for row, b in zip(self.w3, self.b3)]

    def raw_outputs(self, shards: Sequence[Shard], machine: str) -> list[list[float]]:
        """The model's outputs (log1p scale, unclamped, the peak's with the history's estimate in
        them) for each shard of a set running together on `machine`, a shard given as (tokens,
        declared profile or None, elapsed seconds, the default's estimate at its start, its input
        size)."""
        return [self._answered(h) + [b + d for b, d in zip(default_inputs(sh[3]), self._diffs(h))]
                for h, sh in zip(self._hidden(shards, machine), shards)]

    def _hidden(self, shards: Sequence[Shard], machine: str) -> list[list[float]]:
        """The hidden layer for each shard of the set (`raw_outputs`)."""
        d = self.dims
        sums = [self.token_sum(sh[0]) for sh in shards]
        total = [sum(col) for col in zip(*sums)] if sums else []
        n_other = len(shards) - 1
        mvec = self.machine_vector(machine)
        out: list[list[float]] = []
        for (_, profile, elapsed, default, size), own in zip(shards, sums):
            shard = list(own)
            if profile:
                prow = self._row.unpack_from(self._map, self._prof_off + 4 * d.embed * bucket(profile, d.profiles))
                shard = [a + b for a, b in zip(shard, prow)]
            neigh = [(t - o) / n_other for t, o in zip(total, own)] if n_other > 0 else [0.0] * d.embed
            x = [*shard, *neigh, math.log1p(max(0.0, elapsed)), math.log1p(n_other), *default_inputs(default),
                 *size_scalars(size), *mvec]
            out.append([max(0.0, b + sum(w * v for w, v in zip(row, x))) for row, b in zip(self.w1, self.b1)])
        return out

    def predict(self, shards: Sequence[Shard], machine: str) -> list[tuple[float, ...]]:
        """For each shard: (memory GiB, CPU cores, remaining s, peak memory GiB over the remaining
        run), each as (q_lo, q_hi) pairs in that order, in their units; a pair is put in order when
        the network crossed it."""
        return [_pairs([math.expm1(max(0.0, t)) for t in self._answered(h)] + self._peaks(h, sh[3]))
                for h, sh in zip(self._hidden(shards, machine), shards)]

    def _peaks(self, h: Sequence[float], default: Sequence[float]) -> list[float]:
        """The peak (typical, high; GiB) of the hidden layer `h`: the default's, `default`'s first
        two, moved by the learned differences (`from_history`)."""
        return [from_history(v, d) for v, d in zip(default, self._diffs(h))]

    def roll(self, tokens: Sequence[str], profile: str | None, neighbours: Sequence[Sequence[str]], machine: str,
             default: Sequence[float], size: InputSize, points: int = 16) -> tuple[float, ...]:
        """The model rolled forward over a shard's run from its start, with the shards running
        beside it then (`neighbours`, their token lists) as its neighbours throughout, the
        default's estimate at its start (`default`, as `default_inputs` takes it) and its input
        size (`size`, as `size_scalars` takes it): the
        remaining time and the peak memory over the run at the start (q_lo, q_hi), and at
        `points` evenly spaced times over that median remaining time the memory and CPU. Returns
        (memory: mean of q_lo, max of q_hi; CPU: mean of q_lo, mean of q_hi; remaining time q_lo,
        q_hi; peak memory q_lo, q_hi), in their units.

        Work: a token sum per neighbour and one first layer (`hidden x inputs`); each point
        then only adds the elapsed time's column and takes the second layer (`hidden` +
        `PEAK x hidden`), the start also the peak's differences (`PEAK_DIFFS x hidden`): only the
        elapsed time varies along the roll."""
        d = self.dims
        shard = self.token_sum(tokens)
        if profile:
            prow = self._row.unpack_from(self._map, self._prof_off + 4 * d.embed * bucket(profile, d.profiles))
            shard = [a + b for a, b in zip(shard, prow)]
        n = len(neighbours)
        neigh = [0.0] * d.embed
        for toks in neighbours:
            neigh = [a + b for a, b in zip(neigh, self.token_sum(toks))]
        if n:
            neigh = [v / n for v in neigh]
        x = [*shard, *neigh, 0.0, math.log1p(n), *default_inputs(default), *size_scalars(size),
             *self.machine_vector(machine)]
        e_col = 2 * d.embed  # the input log1p(elapsed_s)
        base = [b + sum(w * v for w, v in zip(row, x)) for row, b in zip(self.w1, self.b1)]
        col = [row[e_col] for row in self.w1]

        def hidden(t: float) -> list[float]:
            le = math.log1p(max(0.0, t))
            return [max(0.0, z + w * le) for z, w in zip(base, col)]

        def answered(h: Sequence[float]) -> list[float]:
            return [math.expm1(max(0.0, t)) for t in self._answered(h)]

        start = hidden(0.0)
        first = answered(start)
        rem_lo, rem_hi = min(first[4], first[5]), max(first[4], first[5])
        peak_lo, peak_hi = sorted(self._peaks(start, default))
        k = max(1, points)
        mem_lo = mem_hi = cpu_lo = cpu_hi = 0.0
        for i in range(k):
            y = first if i == 0 else answered(hidden(rem_lo * i / k))
            mem_lo += min(y[0], y[1])
            mem_hi = max(mem_hi, y[0], y[1])
            cpu_lo += min(y[2], y[3])
            cpu_hi += max(y[2], y[3])
        return (mem_lo / k, mem_hi, cpu_lo / k, cpu_hi / k, rem_lo, rem_hi, peak_lo, peak_hi)


def _pairs(v: Sequence[float]) -> tuple[float, ...]:
    """The outputs `v` (q_lo, q_hi of each quantity) with each pair put in order."""
    out: list[float] = []
    for i in range(0, len(v), 2):
        out += [min(v[i], v[i + 1]), max(v[i], v[i + 1])]
    return tuple(out)
