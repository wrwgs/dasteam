"""Run records from the queue's logs: the neighbour tracker, the record of a series line, and
the rebuild of the run-data file from the event and series logs.

The dispatcher and the rebuild build records by the same code from the same lines: the
tracker follows the event log's `start` events and the events that end a run (`end`, `cancel`,
`lost`, `kill`, `preempt`), and `record_from_series` turns a series line into a `RunRecord`
with the neighbours the tracker knows at that moment. The rebuild replays the logs (archive,
previous file, current file) merged by time. With workload records, a series tied to
its terminal event follows that event in journal order. Legacy reconstruction keeps
its original series-first ordering.

Legacy neighbours are the other runs on its machine whose time overlaps it.
Workload records freeze the actual start prediction's neighbours for all slots.
Legacy reconstruction keeps at most `NEIGHBOURS_MAX` inferred neighbours by
duration of overlap (ties: earlier start first). A run's default
estimate (`RunRecord.default`) is its `start` event's, which the tracker keeps until the run's
record is built (at most `DEFAULTS_MAX` runs, oldest dropped first).
"""

from __future__ import annotations

import fcntl
import gzip
import heapq
import json
import os
from itertools import groupby
from collections import deque
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .workload_model import VERSION as WORKLOAD_MODEL_VERSION, VOCABULARY, model_key, shard_tokens
from .runrecord import Neighbour, RunRecord, start_default
from .runstore import RunStoreError, RunStoreWriter

NEIGHBOURS_MAX = 128
DEFAULTS_MAX = 65536
START_EV = "start"
CLOSE_EVS = frozenset({"end", "cancel", "lost", "kill", "preempt"})
_EV_MARKS = tuple(f'"ev":"{e}"'.encode() for e in (START_EV, *sorted(CLOSE_EVS)))


@dataclass
class _Interval:
    key: tuple[str, str]  # (job, shard): a shard runs at most one attempt at a time
    start: float
    tokens: tuple[str, ...]
    end: float | None = None


class NeighbourTracker:
    """The runs of each machine that are running, and those that ended but may still overlap a
    running one (ended after the earliest running start); fed with event-log records.

    Work: O(1) per event amortized; a `start` also drops the ended runs no running run
    overlaps any more. `neighbours` visits the machine's retained runs once."""

    def __init__(self, local_name: str, *, workload: bool = False) -> None:
        self.local_name = local_name
        self.workload = workload
        self._workload_starts: dict[tuple[str, str, int], tuple[Any, str, dict[str, Any]]] = {}
        self._open: dict[str, dict[tuple[str, str], _Interval]] = {}  # by machine, in start order
        self._closed: dict[str, deque[_Interval]] = {}  # by machine, in end order
        self._machine_of: dict[tuple[str, str], str] = {}
        self._defaults: dict[tuple[str, str], tuple[float, float, float, float]] = {}  # in start order

    def machine(self, worker: Any) -> str:
        return str(worker) if worker else self.local_name

    def observe(self, rec: dict[str, Any], *, workload_tokens: list[str] | None = None) -> None:
        ev = rec.get("ev")
        if ev != START_EV and ev not in CLOSE_EVS:
            return
        job, shard, t = rec.get("job"), rec.get("shard"), rec.get("t")
        if job is None or shard is None or not isinstance(t, (int, float)):
            return
        key = (str(job), str(shard))
        if ev == START_EV:
            self._drop_open(key)
            m = self.machine(rec.get("worker"))
            opened = self._open.setdefault(m, {})
            context = rec
            if self.workload:
                payload = rec.get("workload_model")
                attempt = rec.get("attempt")
                if isinstance(payload, dict) and payload.get("version") == WORKLOAD_MODEL_VERSION:
                    context = payload
                    if type(attempt) is int:
                        attempt_key = (*key, attempt)
                        self._workload_starts.pop(attempt_key, None)
                        self._workload_starts[attempt_key] = (rec.get("key_workload"), m, payload)
                        if len(self._workload_starts) > DEFAULTS_MAX:
                            del self._workload_starts[next(iter(self._workload_starts))]
            tokens = tuple(context.get("tokens") or ())
            if workload_tokens is not None:
                tokens = tuple(workload_tokens)
            elif self.workload and context is rec:
                tokens = tuple("legacy:" + token for token in tokens)
            elif not self.workload:
                tokens = tuple(shard_tokens(rec, tokens))
            opened[key] = _Interval(key, float(t), tokens)
            self._machine_of[key] = m
            self._prune(m)
            self._defaults.pop(key, None)
            d = start_default(context)
            if d is not None:
                self._defaults[key] = d
                if len(self._defaults) > DEFAULTS_MAX:
                    del self._defaults[next(iter(self._defaults))]
            return
        m = self._machine_of.pop(key, None)
        if m is None:
            return
        iv = self._open[m].pop(key)
        iv.end = float(t)
        self._closed.setdefault(m, deque()).append(iv)

    def _drop_open(self, key: tuple[str, str]) -> None:
        m = self._machine_of.pop(key, None)
        if m is not None:
            self._open[m].pop(key, None)

    def _prune(self, m: str) -> None:
        closed = self._closed.get(m)
        if not closed:
            return
        opened = self._open.get(m)
        first = next(iter(opened.values())).start if opened else None
        while closed and (first is None or closed[0].end < first):  # type: ignore[operator]
            closed.popleft()

    def retain(self, running: set[tuple[str, str]]) -> None:
        """Forget the running entries of shards that are not running (one that ended while no
        dispatcher ran, replayed from the log without its end)."""
        for key in [k for k in self._machine_of if k not in running]:
            self._drop_open(key)

    def has_workload_start(self, line: dict[str, Any]) -> bool:
        """Only a start captured for this attempt is eligible to yield a workload record."""
        return (str(line.get("job")), str(line.get("shard")), line.get("attempt")) in self._workload_starts

    def take_workload(self, key: tuple[str, str], line: dict[str, Any]) -> dict[str, Any] | None:
        attempt = line.get("attempt")
        if type(attempt) is not int:
            return None
        attempt_key = (*key, attempt)
        row = self._workload_starts.get(attempt_key)
        if row is None or row[:2] != (line.get("key_workload"), self.machine(line.get("worker"))):
            return None
        self._workload_starts.pop(attempt_key)
        return row[2]

    def take_default(self, key: tuple[str, str]) -> tuple[float, float, float, float] | None:
        """The default's estimate the run's `start` event recorded, forgotten as it is taken."""
        return self._defaults.pop(key, None)

    def running(self, machine: str, key: tuple[str, str]) -> list[tuple[str, ...]]:
        """The token lists of the runs running on `machine` other than `key`."""
        return [iv.tokens for k, iv in self._open.get(machine, {}).items() if k != key]

    def neighbours(self, key: tuple[str, str], machine: str, start: float, end: float) -> tuple[Neighbour, ...]:
        """The runs on `machine` other than `key` overlapping `[start, end)`, at most
        `NEIGHBOURS_MAX` by longest overlap, ordered by start."""
        found: list[tuple[float, float, tuple[str, ...]]] = []  # (overlap, start, tokens)
        for iv in (*self._open.get(machine, {}).values(), *self._closed.get(machine, ())):
            if iv.key == key:
                continue
            iv_end = end if iv.end is None else min(iv.end, end)
            if iv.start < end and iv_end > start:
                found.append((iv_end - max(iv.start, start), iv.start, iv.tokens))
        if len(found) > NEIGHBOURS_MAX:
            found = heapq.nsmallest(NEIGHBOURS_MAX, found, key=lambda f: (-f[0], f[1], f[2]))
        found.sort(key=lambda f: (f[1], f[2]))
        return tuple(Neighbour(tokens=tok, offset_s=round(s - start, 3)) for _, s, tok in found)


def key_tokens(key_exact: str) -> tuple[str, ...]:
    """The command tokens `key_exact` holds (its first eight), for lines written before series
    lines and start events carried `tokens`."""
    return tuple(key_exact.split("|", 1)[-1].split())


def record_from_series(line: dict[str, Any], tracker: NeighbourTracker) -> RunRecord | None:
    """The run record of a series-log line, with the neighbours `tracker` knows now; None for a
    line without a usable series."""
    series = line.get("series")
    if not isinstance(series, dict):
        return None
    try:
        mem = tuple(float(v) for v in series["mem_gib"])
        cpu = tuple(float(v) for v in series["cpu_cores"])
        interval_s = float(series["interval_s"])
        end = float(line["t"])
        wall_s = float(line["wall_s"])
        exit_code = int(line["exit"])
        key_exact = str(line["key_exact"])
        key = (str(line["job"]), str(line["shard"]))
    except (KeyError, TypeError, ValueError):
        return None
    started = line.get("started_at")
    start = float(started) if isinstance(started, (int, float)) else end - wall_s
    machine = tracker.machine(line.get("worker"))
    tokens = tuple(line.get("tokens") or key_tokens(key_exact))
    default = tracker.take_default(key) if not tracker.workload else None
    if tracker.workload:
        workload = tracker.take_workload(key, line)
        if workload is None or workload.get("machine") != machine:
            return None
        default = start_default(workload)
        if default is None:
            return None
        snapshot = workload.get("neighbours")
        if not isinstance(snapshot, (list, tuple)) or any(
            not isinstance(peer, (list, tuple)) or any(not isinstance(token, str) for token in peer)
            for peer in snapshot
        ):
            return None
        neighbours = tuple(Neighbour(tuple(peer), 0.0) for peer in snapshot)
        workload_tokens, workload_key = workload.get("tokens"), workload.get("key_exact")
        if (not isinstance(workload_tokens, (tuple, list)) or not workload_tokens
                or any(not isinstance(token, str) for token in workload_tokens)
                or not isinstance(workload_key, str)):
            return None
        tokens = tuple(workload_tokens)
        key_exact = workload_key
    else:
        neighbours = tracker.neighbours(key, machine, start, end)
        tokens = tuple(shard_tokens(line, tokens))
        key_exact = model_key(line)
    status = line.get("state") or ("done" if exit_code == 0 else "failed")
    peak, peak_at = line.get("peak_gib"), line.get("peak_at_s")
    inputs = line.get("inputs_size")
    inputs = inputs if isinstance(inputs, dict) else {}
    return RunRecord(
        tokens=tokens, key_exact=key_exact, machine=machine, start=start, wall_s=wall_s, status=str(status),
        exit_code=exit_code, interval_s=interval_s, mem_gib=mem, cpu_cores=cpu,
        neighbours=neighbours,
        peak_gib=float(peak) if isinstance(peak, (int, float)) else None,
        peak_at_s=float(peak_at) if isinstance(peak_at, (int, float)) else None,
        input_files=_count(inputs.get("files")), input_bytes=_count(inputs.get("bytes")),
        input_unknown=_count(inputs.get("unknown")),
        default=default, workload_context=WORKLOAD_MODEL_VERSION if tracker.workload else None,
        vocabulary=None if tracker.workload else VOCABULARY,
        memory_v1=(line["memory_v1"] if isinstance(line.get("memory_v1"), dict) else
                   {"private_peak_gib": max(mem), "mapped_peak_gib": None, "source": "sampled_only"} if mem else None),
    )


def _count(v: Any) -> int | None:
    """A series line's count (an `inputs_size` entry), None when absent or not a count."""
    return v if isinstance(v, int) and not isinstance(v, bool) and v >= 0 else None


# --- reading the logs ---------------------------------------------------------------------


def log_files(path: Path, archive_dir: Path) -> list[Path]:
    """A log's files, oldest first: its archived files (`<name>.<rotation epoch ms>[.gz]`),
    the previous file (`.1`) and the current one, those that exist."""
    archived: list[tuple[int, Path]] = []
    if archive_dir.is_dir():
        prefix = path.name + "."
        for p in archive_dir.iterdir():
            if not p.name.startswith(prefix):
                continue
            stamp = p.name[len(prefix):].removesuffix(".gz")
            if stamp.isdigit() and not p.name.endswith(".tmp"):
                archived.append((int(stamp), p))
    archived.sort()
    # A file being compressed exists both plain and as `.gz` only while the `.gz` is a `.tmp`;
    # a finished `.gz` and a leftover plain copy are the same data: read one.
    seen: set[int] = set()
    files: list[Path] = []
    for stamp, p in archived:
        if stamp in seen:
            continue
        seen.add(stamp)
        gz = archive_dir / f"{path.name}.{stamp}.gz"
        files.append(gz if gz.exists() else p)
    files += [p for p in (path.with_name(path.name + ".1"), path) if p.exists()]
    return files


def _lines(files: Iterable[Path]) -> Iterator[bytes]:
    for p in files:
        opener = gzip.open if p.name.endswith(".gz") else open
        try:
            with opener(p, "rb") as f:
                yield from f
        except (OSError, EOFError):
            continue  # an unreadable or truncated file ends its part of the log


def _parse(raw: bytes) -> dict[str, Any] | None:
    try:
        rec = json.loads(raw)
    except ValueError:
        return None  # a torn last line
    return rec if isinstance(rec, dict) and isinstance(rec.get("t"), (int, float)) else None


def run_events(files: Iterable[Path]) -> Iterator[dict[str, Any]]:
    """The event log's `start` and run-ending records, in log order."""
    for raw in _lines(files):
        if any(m in raw for m in _EV_MARKS):
            rec = _parse(raw)
            if rec is not None:
                yield rec


def series_lines(files: Iterable[Path]) -> Iterator[dict[str, Any]]:
    for raw in _lines(files):
        rec = _parse(raw)
        if rec is not None:
            yield rec


def replay(tracker: NeighbourTracker, files: Iterable[Path]) -> None:
    """Feed the tracker the run events of an event log (a dispatcher's start)."""
    for rec in run_events(files):
        tracker.observe(rec)


def first_t(files: Iterable[Path]) -> float | None:
    """The time of the first record of a log (its oldest file first), None for an empty log: a
    run that started before it has neighbours the log does not show."""
    for raw in _lines(files):
        rec = _parse(raw)
        if rec is not None:
            return float(rec["t"])
    return None


def _line_start(line: dict[str, Any]) -> float | None:
    """A series line's run start (`record_from_series`'s), None when it has none."""
    started = line.get("started_at")
    if isinstance(started, (int, float)):
        return float(started)
    wall = line.get("wall_s")
    return float(line["t"]) - float(wall) if isinstance(wall, (int, float)) else None


def _ordered_workload_lines(merged: Iterable[tuple[float, int, int, dict[str, Any]]]
                            ) -> Iterator[tuple[float, int, int, dict[str, Any]]]:
    """At a timestamp tie place a workload series after its matching terminal event."""
    for _, group in groupby(merged, key=lambda row: row[0]):
        series: dict[tuple[Any, Any, Any], list[tuple[float, int, int, dict[str, Any]]]] = {}
        for row in group:
            rec = row[3]
            if row[1] == 0:
                key = (rec.get("job"), rec.get("shard"), rec.get("attempt"))
                series.setdefault(key, []).append(row)
                continue
            yield row
            if rec.get("ev") in CLOSE_EVS:
                key = (rec.get("job"), rec.get("shard"), rec.get("attempt"))
                yield from series.pop(key, ())
        for pending in series.values():
            yield from pending


def records_from_logs(event_files: list[Path], series_files: list[Path], local_name: str,
                      stats: dict[str, float] | None = None, *, workload: bool = False) -> Iterator[RunRecord]:
    """Every run record the logs hold, in the order the dispatcher wrote them. With `stats`, it
    counts under `key_tokens` the records whose series line has no full token list (written
    before lines carried `tokens`), which take the first eight tokens `key_exact` holds, and
    puts under `newest_start` the latest start of a run in the series log, before it yields
    the first record (it reads the series log once before the records)."""
    # Start events written before they carried `tokens` take the series line's (key_exact) ones;
    # series lines written before they carried `peak_at_s` take their `end` event's.
    old_tokens: dict[tuple[str, str, Any], tuple[str, ...]] = {}
    old_peak_at = False
    newest: float | None = None
    for line in series_lines(series_files):
        if "tokens" not in line and "key_exact" in line:
            old_tokens[(str(line.get("job")), str(line.get("shard")), line.get("attempt"))] = key_tokens(
                str(line["key_exact"]))
        old_peak_at = old_peak_at or "peak_at_s" not in line
        start = _line_start(line)
        if start is not None and (newest is None or start > newest):
            newest = start
    if stats is not None and newest is not None:
        stats["newest_start"] = newest
    peak_at: dict[tuple[str, str, Any], Any] = {}
    if old_peak_at:
        for ev in run_events(event_files):
            if ev.get("ev") == "end" and ev.get("peak_at_s") is not None:
                peak_at[(str(ev.get("job")), str(ev.get("shard")), ev.get("attempt"))] = ev["peak_at_s"]
    tracker = NeighbourTracker(local_name, workload=workload)
    if workload and stats is not None:
        stats["workload_incompatible"] = 0
    merged = heapq.merge(
        ((float(s["t"]), 0, i, s) for i, s in enumerate(series_lines(series_files))),
        ((float(e["t"]), 1, i, e) for i, e in enumerate(run_events(event_files))),
    )
    lines = _ordered_workload_lines(merged) if workload else merged
    for _, kind, _, rec in lines:
        if kind == 1:
            if rec.get("ev") == START_EV and "tokens" not in rec:
                rec["tokens"] = old_tokens.get((str(rec.get("job")), str(rec.get("shard")), rec.get("attempt")), ())
            tracker.observe(rec)
            continue
        if "peak_at_s" not in rec:
            rec["peak_at_s"] = peak_at.get((str(rec.get("job")), str(rec.get("shard")), rec.get("attempt")))
        run = record_from_series(rec, tracker)
        if run is not None:
            if stats is not None and "tokens" not in rec:
                stats["key_tokens"] = stats.get("key_tokens", 0) + 1
            yield run
        elif stats is not None and workload and rec.get("key_workload"):
            stats["workload_incompatible"] = stats.get("workload_incompatible", 0) + 1


def rebuild(path: Path, event_files: list[Path], series_files: list[Path], local_name: str) -> tuple[int, int]:
    """Rebuild the run-data file at `path` from the logs: written beside it, then put in its
    place under the writer's lock (refused while a dispatcher writes it). Returns
    `(stored, dropped)`."""
    tmp = path.with_name(path.name + ".rebuild")
    tmp.unlink(missing_ok=True)
    stored = dropped = 0
    with RunStoreWriter(tmp) as w:
        for rec in records_from_logs(event_files, series_files, local_name):
            if w.append(rec):
                stored += 1
            else:
                dropped += 1
        w.flush()
    try:
        held = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        os.replace(tmp, path)
        return stored, dropped
    try:
        try:
            fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            tmp.unlink(missing_ok=True)
            raise RunStoreError(f"run-data file {path} is held by its writer (the dispatcher); stop it first") from e
        os.replace(tmp, path)
    finally:
        os.close(held)
    return stored, dropped
