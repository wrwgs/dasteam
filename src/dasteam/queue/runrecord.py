"""One finished shard run as the shard-dynamics model learns from it (`RunRecord`).

The dispatcher builds one when a run finishes and stores it in the run-data file
(`runstore.py`); `queue run-data rebuild` builds the same records from the event and series
logs. A trainer reads them as an `Iterable[RunRecord]`. Stdlib only.
"""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Neighbour:
    """Another shard run that ran on the same machine at the same time as a run."""

    tokens: tuple[str, ...]  # its full normalized command tokens
    offset_s: float  # its start minus the run's start, seconds (negative: it started before)


@dataclass(frozen=True)
class RunRecord:
    """A finished shard run: identity, machine, outcome, resource series and neighbours.

    `mem_gib` and `cpu_cores` are the series log's slots: one value per `interval_s` seconds
    from the start (at most 240 slots; the last slot may be partial), the largest private
    memory sampled in the slot and the cores used on average in it."""

    tokens: tuple[str, ...]  # full normalized command tokens (`manifest.normalize_cmd_tokens`)
    key_exact: str  # the shard's exact history key (project and the first 8 tokens)
    machine: str  # worker name, or the queue's local name for the dispatcher's host
    start: float  # epoch seconds the run started
    wall_s: float  # wall seconds of the run
    status: str  # end state: "done", "failed" or "cancelled"
    exit_code: int  # the run's exit code
    interval_s: float  # seconds per series slot
    mem_gib: tuple[float, ...]  # memory series, GiB per slot
    cpu_cores: tuple[float, ...]  # CPU series, cores per slot
    neighbours: tuple[Neighbour, ...]  # runs overlapping this one on the same machine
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
