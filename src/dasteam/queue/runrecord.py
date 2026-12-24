# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""One finished shard run as the shard-dynamics model learns from it (`RunRecord`).

The dispatcher builds one when a run finishes and stores it in the run-data file
(`runstore.py`); `queue run-data rebuild` builds the same records from the event and series
logs. A trainer reads them as an `Iterable[RunRecord]`. Stdlib only.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping

from .workload_model import VOCABULARY


@dataclass(frozen=True)
class Neighbour:
    """Another shard run that ran on the same machine at the same time as a run."""

    tokens: tuple[str, ...]  # its model tokens (`workload_model.shard_tokens`)
    offset_s: float  # its start minus the run's start, seconds (negative: it started before)


@dataclass(frozen=True)
class RunRecord:
    """A finished shard run: identity, machine, outcome, resource series and neighbours.

    `mem_gib` and `cpu_cores` are the series log's slots: one value per `interval_s` seconds
    from the start (at most 240 slots; the last slot may be partial), the largest private
    memory sampled in the slot and the cores used on average in it."""

    tokens: tuple[str, ...]  # its model tokens (`workload_model.shard_tokens`)
    key_exact: str  # its model key (`workload_model.model_key`): its workload key, else its command key
    machine: str  # worker name (the queue's local name in a record from before every shard ran on a worker)
    start: float  # epoch seconds the run started
    wall_s: float  # wall seconds of the run
    status: str  # end state: "done", "failed" or "cancelled"
    exit_code: int  # the run's exit code
    interval_s: float  # seconds per series slot
    mem_gib: tuple[float, ...]  # memory series, GiB per slot
    cpu_cores: tuple[float, ...]  # CPU series, cores per slot
    neighbours: tuple[Neighbour, ...]  # the runs that overlapped it on its machine
    # The run's memory peak (its receipt: the largest memory sampled, or the largest child's
    # maximum resident set, which a slot's samples can miss) and when the sampled peak was
    # reached (seconds from the start); None when the line has none.
    peak_gib: float | None = None
    peak_at_s: float | None = None
    # The size of the shard's named inputs (`manifest.inputs_size`), taken once at its submit:
    # how many it names, the total bytes of those that were regular files then, and how many were
    # not (unknown); None when it names none, or the record was written before the fields existed.
    input_files: int | None = None
    input_bytes: int | None = None
    input_unknown: int | None = None
    # The default predictor's estimate at the run's start, as its `start` event recorded it
    # (`DEFAULT_FIELDS`: typical and high peak memory GiB, cores, expected seconds, from the
    # history of the runs finished before it); None when the event has none.
    default: tuple[float, float, float, float] | None = None
    # The model vocabulary its tokens and neighbours are in (`workload_model.VOCABULARY`, of a record
    # made now); None for a record stored before one vocabulary served every shard, which is not
    # learned from.
    vocabulary: int | None = VOCABULARY
    # Its declared profile (`workload_model.model_profile` of its series line), the name of its
    # profile vector; None when it declared none, or the record was stored before the field existed.
    profile: str | None = None
    memory_v1: dict[str, Any] | None = None  # private and mapped peaks, when measured

    @property
    def input_size(self) -> tuple[int, int] | None:
        """(files, bytes) of the run's named inputs at its submit, the model's input size
        (`model_weights.size_scalars`); None without both."""
        if self.input_files is None or self.input_bytes is None:
            return None
        return (self.input_files, self.input_bytes)


# The `start` event's fields that hold the default predictor's estimate (`RunRecord.default`).
DEFAULT_FIELDS = ("typical_gib", "bound_gib", "need_cores", "expected_s")


def start_default(ev: Mapping[str, Any]) -> tuple[float, float, float, float] | None:
    """The default's estimate a `start` event recorded (`DEFAULT_FIELDS`), None without all of them."""
    vals = [ev.get(k) for k in DEFAULT_FIELDS]
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) for v in vals):
        return None
    return (float(vals[0]), float(vals[1]), float(vals[2]), float(vals[3]))
