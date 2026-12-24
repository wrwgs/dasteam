# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The run-data file (`runstore.py`), its records from the logs (`rundata.py`), and the archive of
rotated logs (`eventlog.LogArchive`). Synthetic data only."""

from __future__ import annotations

import gzip
import io
import json
import os
import tempfile
import threading
import time
import unittest
import zlib
from contextlib import redirect_stderr, redirect_stdout
from dataclasses import replace
from pathlib import Path
from unittest import mock

from dasteam.machine_names import MachineNames
from dasteam.queue import cli as queue_cli
from dasteam.queue import rundata, runstore
from dasteam.queue.eventlog import LogArchive, QueueEventLog, QueueSeriesLog
from dasteam.queue.manifest import normalize_cmd_keys, normalize_cmd_tokens
from dasteam.queue.rundata import NeighbourTracker, log_files, record_from_series, records_from_logs, rebuild
from dasteam.queue.runrecord import Neighbour, RunRecord
from dasteam.queue.runstore import RunStoreError, RunStoreReader, RunStoreWriter, decode, encode

HERE = MachineNames(coordinators={"q": "here"})  # the queue's runs without a worker ran "here"

SMALL = {"sets": 2, "ways": 2, "ring": 3, "slot_bytes": 4096}


def rec(key: str, n: int, *, machine: str = "m", neighbours: tuple[Neighbour, ...] = ()) -> RunRecord:
    return RunRecord(
        tokens=tuple(key.split("|", 1)[-1].split()) + (f"arg{n}",), key_exact=key, machine=machine,
        start=1000.0 + n, wall_s=2.5, status="done", exit_code=0, interval_s=1.0,
        mem_gib=(0.5, 1.25, 0.75), cpu_cores=(1.0, 2.0, 0.5), neighbours=neighbours,
    )


class TestRunStore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "queue-q-runs.bin"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_ring_keeps_the_newest_runs_of_each_shard_in_order(self) -> None:
        nb = (Neighbour(tokens=("lake", "build"), offset_s=-1.5),)
        with RunStoreWriter(self.path, **SMALL) as w:
            for n in range(5):
                self.assertTrue(w.append(rec("p|make a", n, neighbours=nb)))
            w.append(rec("p|make b", 9))
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.geometry, (2, 2, 3, 4096))
            self.assertEqual(r.runs("p|make a"), [rec("p|make a", n, neighbours=nb) for n in (2, 3, 4)])
            self.assertEqual(r.runs("p|make b"), [rec("p|make b", 9)])
            self.assertEqual(r.runs("p|absent"), [])
            self.assertEqual([seq for seq, _ in r.records()], [3, 4, 5, 6])
            self.assertEqual([x.key_exact for _, x in r.records(since_seq=5)], ["p|make b"])
            self.assertEqual(len(list(r)), 4)

    def test_a_reopened_writer_continues_the_sequence(self) -> None:
        with RunStoreWriter(self.path, **SMALL) as w:
            w.append(rec("p|a", 1))
        with RunStoreWriter(self.path) as w:  # the file's geometry, not the defaults
            w.append(rec("p|a", 2))
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.geometry, (2, 2, 3, 4096))
            self.assertEqual([(seq, x.start) for seq, x in r.records()], [(1, 1001.0), (2, 1002.0)])

    def test_a_full_set_gives_its_least_recently_written_shard_to_a_new_key(self) -> None:
        keys: dict[int, list[str]] = {}
        n = 0
        while not any(len(v) >= 3 for v in keys.values()):  # three keys of one set (2 ways)
            k = f"p|cmd {n}"
            keys.setdefault(runstore.key_hash(k) % 2, []).append(k)
            n += 1
        a, b, c = next(v for v in keys.values() if len(v) >= 3)[:3]
        with RunStoreWriter(self.path, **SMALL) as w:
            for i, k in enumerate([a, a, b, a, c]):  # b is written longest ago when c comes
                w.append(rec(k, i))
        with RunStoreReader(self.path) as r:
            self.assertEqual([x.start for x in r.runs(a)], [1000.0, 1001.0, 1003.0])
            self.assertEqual(r.runs(b), [])
            self.assertEqual(r.runs(c), [rec(c, 4)])  # b's run left in the ring is not c's

    def test_a_located_record_reads_again_until_its_slot_is_reused(self) -> None:
        with RunStoreWriter(self.path, **SMALL) as w:
            w.append(rec("p|make a", 0))
            w.append(rec("p|make b", 1))
            with RunStoreReader(self.path) as r:
                rows = sorted(r.located())
                self.assertEqual([(seq, x.key_exact) for seq, _, _, x in rows], [(1, "p|make a"), (2, "p|make b")])
                self.assertEqual([seq for seq, _, _, _ in r.located(since_seq=1)], [2])
                seq, idx, pos, first = rows[0]
                self.assertEqual(r.record_at(idx, pos, seq), first)
                self.assertIsNone(r.record_at(idx, pos, seq + 7))  # another run's sequence number
                self.assertIsNone(r.record_at(idx, 99, seq))
                for n in range(2, 5):  # the ring of 3 comes round to the first slot
                    w.append(rec("p|make a", n))
                self.assertIsNone(r.record_at(idx, pos, seq))

    def test_torn_writes_read_as_absent_never_as_data(self) -> None:
        with RunStoreWriter(self.path, **SMALL) as w:
            w.append(rec("p|a", 1))
            w.append(rec("p|a", 2))
        with RunStoreReader(self.path) as r:
            view = r._view
            idx = view.find(runstore.key_hash("p|a"))
            assert idx is not None
            slot0, slot1 = view.slot_at(idx, 0), view.slot_at(idx, 1)
            entry = view.geo.table_at + idx * runstore.SHARD_BYTES
        with self.path.open("r+b") as f:  # half of a new payload over run 1, its header not yet
            f.seek(slot0 + runstore.SLOT_HEADER_BYTES)
            f.write(b"\xff" * 40)
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.runs("p|a"), [rec("p|a", 2)])
        with self.path.open("r+b") as f:  # a header whose payload was never written
            f.seek(slot1 + 8)
            f.write((99).to_bytes(8, "little"))
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.runs("p|a"), [])
        with self.path.open("r+b") as f:  # a torn shard entry: the shard reads as empty
            f.seek(entry + 8)
            f.write(b"\x07")
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.records(), [])

    def test_bad_files_are_refused(self) -> None:
        self.path.write_bytes(b"\0" * 8192)
        with self.assertRaisesRegex(RunStoreError, "bad magic"):
            RunStoreReader(self.path)
        self.path.unlink()
        with RunStoreWriter(self.path, **SMALL):
            pass
        data = bytearray(self.path.read_bytes())
        data[8:12] = (2).to_bytes(4, "little")  # a format version this code does not know
        self.path.write_bytes(bytes(data))
        with self.assertRaisesRegex(RunStoreError, "bad magic or header checksum"):
            RunStoreReader(self.path)
        head = runstore._HEAD.pack(runstore.MAGIC, 2, 2, 2, 3, 4096)  # with its checksum
        data[: len(head) + 4] = head + zlib.crc32(head).to_bytes(4, "little")
        self.path.write_bytes(bytes(data))
        with self.assertRaisesRegex(RunStoreError, "format version 2"):
            RunStoreReader(self.path)

    def test_a_record_too_large_for_a_slot_is_dropped_and_counted(self) -> None:
        big = RunRecord(tokens=tuple(os.urandom(16).hex() for _ in range(400)), key_exact="p|big", machine="m",
                        start=1.0, wall_s=1.0, status="done", exit_code=0, interval_s=1.0, mem_gib=(), cpu_cores=(),
                        neighbours=())
        with RunStoreWriter(self.path, **SMALL) as w:
            self.assertFalse(w.append(big))
            self.assertTrue(w.append(rec("p|a", 1)))
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.dropped(), 1)
            self.assertEqual(r.runs("p|big"), [])

    def test_one_writer_at_a_time(self) -> None:
        with RunStoreWriter(self.path, **SMALL):
            with self.assertRaisesRegex(RunStoreError, "held by another writer"):
                RunStoreWriter(self.path)
        RunStoreWriter(self.path).close()

    def test_a_network_filesystem_is_refused(self) -> None:
        with mock.patch.object(runstore, "detect_fs_type", return_value="nfs4"):
            with self.assertRaisesRegex(RunStoreError, "nfs4 filesystem"):
                RunStoreWriter(self.path)
        with mock.patch.object(runstore, "detect_fs_type", return_value="virtiofs"):
            with self.assertRaisesRegex(RunStoreError, "virtiofs filesystem"):
                RunStoreWriter(self.path)
        self.assertFalse(self.path.exists())

    def test_default_geometry_is_the_stated_bound(self) -> None:
        with RunStoreWriter(self.path) as w:
            w.append(rec("p|a", 1))
        self.assertEqual(self.path.stat().st_size, 4096 + 2048 * 32 + 2048 * 16 * 8192)
        with RunStoreReader(self.path) as r:
            self.assertEqual(r.geometry, (128, 16, 16, 8192))
            self.assertFalse(r.replaced())
            self.path.unlink()
            self.assertTrue(r.replaced())


def legacy(*tokens: str) -> tuple[str, ...]:
    """An untagged run's model tokens (`workload_model.shard_tokens`)."""
    return tuple("legacy:" + t for t in tokens)


class TestNeighbours(unittest.TestCase):
    @staticmethod
    def ev(ev: str, t: float, shard: str, worker: str | None = None, tokens: list[str] | None = None) -> dict:
        r = {"t": t, "ev": ev, "job": "j", "shard": shard}
        if worker:
            r["worker"] = worker
        if tokens is not None:
            r["tokens"] = tokens
        return r

    def test_overlapping_runs_on_the_same_machine(self) -> None:
        tr = NeighbourTracker(HERE, "q")
        for e in [
            self.ev("start", 0.0, "a", tokens=["a"]),
            self.ev("start", 1.0, "b", tokens=["b"]),
            self.ev("start", 2.0, "r", worker="w1", tokens=["r"]),  # another machine
            self.ev("end", 3.0, "b"),
            self.ev("start", 4.0, "c", tokens=["c"]),
            self.ev("tick", 4.5, "x"),
            self.ev("start", 10.0, "d", tokens=["d"]),  # starts when a ends: no overlap
        ]:
            tr.observe(e)
        # an untagged run is known by its command tokens under `legacy:` (`workload_model.shard_tokens`)
        self.assertEqual(tr.neighbours(("j", "a"), "here", 0.0, 10.0),
                         (Neighbour(("legacy:b",), 1.0), Neighbour(("legacy:c",), 4.0)))
        self.assertEqual(tr.neighbours(("j", "r"), "w1", 2.0, 5.0), ())
        self.assertEqual(tr.machine(None, 0.0), "here")

    def test_the_longest_overlaps_are_kept_at_the_cap(self) -> None:
        tr = NeighbourTracker(HERE, "q")
        tr.observe(self.ev("start", 0.0, "me", tokens=["me"]))
        for i in range(5):
            tr.observe(self.ev("start", float(i), f"n{i}", tokens=[f"n{i}"]))
            tr.observe(self.ev("end", float(i) + 1.0 + i, f"n{i}"))  # n4 overlaps longest
        with mock.patch.object(rundata, "NEIGHBOURS_MAX", 2):
            got = tr.neighbours(("j", "me"), "here", 0.0, 100.0)
        self.assertEqual(got, (Neighbour(("legacy:n3",), 3.0), Neighbour(("legacy:n4",), 4.0)))

    def test_ended_runs_are_dropped_once_no_running_run_overlaps_them(self) -> None:
        tr = NeighbourTracker(HERE, "q")
        tr.observe(self.ev("start", 0.0, "a", tokens=["a"]))
        tr.observe(self.ev("end", 1.0, "a"))
        tr.observe(self.ev("start", 0.5, "b", tokens=["b"]))
        tr.observe(self.ev("end", 3.0, "b"))
        tr.observe(self.ev("start", 2.0, "c", tokens=["c"]))  # a ended before c: a goes, b stays
        self.assertEqual([iv.key[1] for iv in tr._closed["here"]], ["b"])
        tr.retain(set())  # c no longer runs (ended while no dispatcher ran)
        self.assertEqual(tr._open["here"], {})
        tr.observe(self.ev("start", 5.0, "d", tokens=["d"]))
        self.assertEqual(list(tr._closed["here"]), [])


def series_line(t: float, shard: str, started: float, *, worker: str | None = None, tokens: list[str] | None = None,
                exit_code: int = 0, state: str | None = None, attempt: int = 1) -> dict:
    line = {"t": t, "job": "j1", "shard": shard, "attempt": attempt, "worker": worker, "who": "A",
            "key_exact": f"proj|tool {shard}", "key_family": "proj|tool", "kind": "task", "cores": 1,
            "wall_s": round(t - started, 3), "exit": exit_code, "peak_gib": 1.0, "mean_gib": 0.5,
            "started_at": started, "series": {"interval_s": 1.0, "mem_gib": [0.5, 1.0], "cpu_cores": [1.0, 0.5]}}
    if tokens is not None:
        line["tokens"] = tokens
    if state is not None:
        line["state"] = state
    return line


class TestRecordsFromLogs(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.logs = Path(self.tmp.name) / "logs"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def live(self, steps: list[tuple[str, dict]]) -> list[RunRecord]:
        """What the dispatcher stores: events through the observed event log, each series line
        through the series log and `record_from_series` (as `Dispatcher._log_series`)."""
        tr = NeighbourTracker(HERE, "q")
        events = QueueEventLog(self.logs, "q", observer=tr.observe)
        series = QueueSeriesLog(self.logs, "q")
        out: list[RunRecord] = []
        for kind, r in steps:
            if kind == "ev":
                fields = {k: v for k, v in r.items() if k not in ("t", "ev")}
                events.event(r["ev"], r["t"], **fields)
            else:
                line = series.run(r["t"], **{k: v for k, v in r.items() if k != "t"})
                got = record_from_series(line, tr)
                assert got is not None
                out.append(got)
        return out

    def from_logs(self) -> list[RunRecord]:
        return list(records_from_logs(log_files(self.logs / "queue-q.jsonl", self.logs / "archive"),
                                      log_files(self.logs / "queue-q-series.jsonl", self.logs / "archive"), HERE, "q"))

    def scenario(self) -> list[tuple[str, dict]]:
        ev = TestNeighbours.ev
        return [
            ("ev", {**ev("start", 100.0, "a", tokens=["make", "a", "--full", "x1"]), "job": "j1", "attempt": 1,
                    "typical_gib": 0.8, "bound_gib": 1.25, "need_cores": 0.9, "expected_s": 7.5}),
            ("ev", {**ev("start", 101.0, "b", tokens=["make", "b"]), "job": "j1", "attempt": 1}),
            ("ev", {**ev("start", 101.5, "r", worker="w1", tokens=["make", "r"]), "job": "j1", "attempt": 1}),
            ("ev", {**ev("end", 103.0, "b"), "job": "j1"}),
            ("series", series_line(103.0, "b", 101.0, tokens=["make", "b"], state="done")),
            ("ev", {**ev("start", 103.0, "c", tokens=["make", "c"]), "job": "j1", "attempt": 1}),  # same tick
            ("ev", {**ev("kill", 104.0, "c"), "job": "j1"}),  # no series line, still a neighbour
            ("ev", {**ev("end", 106.0, "r", worker="w1"), "job": "j1"}),
            ("series", series_line(106.0, "r", 101.5, worker="w1", tokens=["make", "r"], exit_code=2,
                                   state="failed")),
            ("ev", {**ev("end", 108.0, "a"), "job": "j1"}),
            ("series", series_line(108.0, "a", 100.0, tokens=["make", "a", "--full", "x1"], state="done")),
        ]

    def test_rebuild_from_the_logs_gives_what_the_dispatcher_stored(self) -> None:
        live = self.live(self.scenario())
        self.assertEqual([r.key_exact for r in live], ["proj|tool b", "proj|tool r", "proj|tool a"])
        b, r, a = live
        self.assertEqual(b.neighbours, (Neighbour(legacy("make", "a", "--full", "x1"), -1.0),))
        self.assertEqual((r.machine, r.status, r.exit_code, r.neighbours), ("w1", "failed", 2, ()))
        self.assertEqual(a.tokens, legacy("make", "a", "--full", "x1"))
        self.assertEqual(a.neighbours, (Neighbour(legacy("make", "b"), 1.0), Neighbour(legacy("make", "c"), 3.0)))
        self.assertEqual((a.start, a.wall_s, a.interval_s, a.mem_gib, a.cpu_cores), (100.0, 8.0, 1.0, (0.5, 1.0), (1.0, 0.5)))
        # the default's estimate its start event recorded; none where the event has none
        self.assertEqual((a.default, b.default), ((0.8, 1.25, 0.9, 7.5), None))
        self.assertEqual(decode(encode(a)), a)
        self.assertEqual(self.from_logs(), live)
        path = Path(self.tmp.name) / "queue-q-runs.bin"
        self.assertEqual(rebuild(path, log_files(self.logs / "queue-q.jsonl", self.logs / "archive"),
                                 log_files(self.logs / "queue-q-series.jsonl", self.logs / "archive"), HERE, "q"), (3, 0))
        with RunStoreReader(path) as rd:
            self.assertEqual(list(rd), live)

    def test_rebuild_reads_archived_and_previous_files_in_order(self) -> None:
        live = self.live(self.scenario())
        for name in ("queue-q.jsonl", "queue-q-series.jsonl"):  # split each log in three files
            lines = (self.logs / name).read_bytes().splitlines(keepends=True)
            third = len(lines) // 3
            (self.logs / "archive").mkdir(exist_ok=True)
            (self.logs / "archive" / f"{name}.1000.gz").write_bytes(gzip.compress(b"".join(lines[:third])))
            (self.logs / f"{name}.1").write_bytes(b"".join(lines[third:2 * third]))
            (self.logs / name).write_bytes(b"".join(lines[2 * third:]) + b'{"t": 1')  # a torn last line
        self.assertEqual(self.from_logs(), live)

    def test_lines_written_before_tokens_take_those_of_key_exact(self) -> None:
        ev = TestNeighbours.ev
        self.live([
            ("ev", {**ev("start", 1.0, "a"), "job": "j1", "attempt": 1}),
            ("ev", {**ev("start", 2.0, "b"), "job": "j1", "attempt": 1}),
            ("ev", {**ev("end", 3.0, "b"), "job": "j1"}),
            ("series", series_line(3.0, "b", 2.0)),
            ("ev", {**ev("end", 4.0, "a"), "job": "j1"}),
            ("series", series_line(4.0, "a", 1.0, exit_code=1)),
        ])
        b, a = self.from_logs()
        self.assertEqual((a.tokens, a.status), (legacy("tool", "a"), "failed"))
        self.assertEqual(a.neighbours, (Neighbour(legacy("tool", "b"), 1.0),))

    def test_the_peak_and_when_it_was_reached(self) -> None:
        ev = TestNeighbours.ev
        # a line written before series lines carried peak_at_s takes its end event's
        self.live([
            ("ev", {**ev("start", 1.0, "a"), "job": "j1", "attempt": 1}),
            ("ev", {**ev("end", 4.0, "a"), "job": "j1", "attempt": 1, "peak_at_s": 2.5}),
            ("series", series_line(4.0, "a", 1.0)),
            ("ev", {**ev("start", 5.0, "b"), "job": "j1", "attempt": 1}),
            ("ev", {**ev("end", 8.0, "b"), "job": "j1", "attempt": 1, "peak_at_s": 9.9}),
            ("series", {**series_line(8.0, "b", 5.0), "peak_at_s": 1.5}),  # the line's own wins
        ])
        a, b = self.from_logs()
        self.assertEqual((a.peak_gib, a.peak_at_s, b.peak_at_s), (1.0, 2.5, 1.5))
        self.assertEqual(decode(encode(a)), a)
        old = json.loads(zlib.decompress(encode(a)))
        del old["peak_gib"], old["peak_at_s"], old["default"]  # a record stored before the fields existed
        self.assertEqual(decode(zlib.compress(json.dumps(old).encode())), replace(a, peak_gib=None, peak_at_s=None))

    def test_rebuild_is_refused_while_the_writer_holds_the_file(self) -> None:
        self.live(self.scenario())
        path = Path(self.tmp.name) / "queue-q-runs.bin"
        files = (log_files(self.logs / "queue-q.jsonl", self.logs / "archive"),
                 log_files(self.logs / "queue-q-series.jsonl", self.logs / "archive"))
        with RunStoreWriter(path, **SMALL):
            with self.assertRaisesRegex(RunStoreError, "held by its writer"):
                rebuild(path, *files, HERE, "q")
        self.assertFalse(path.with_name(path.name + ".rebuild").exists())

    def test_cli_rebuild_and_show(self) -> None:
        home = Path(self.tmp.name)
        self.live(self.scenario())
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            self.assertEqual(queue_cli.run_cli(["--home", str(home), "--queue", "q", "run-data", "show"]), 1)
            self.assertEqual(queue_cli.run_cli(["--home", str(home), "--queue", "q", "run-data", "rebuild"]), 0)
            self.assertEqual(queue_cli.run_cli(["--home", str(home), "--queue", "q", "run-data", "show", "--json"]), 0)
        self.assertIn("3 runs stored, 0 too large", out.getvalue())
        shown = json.loads(out.getvalue().splitlines()[-1])
        self.assertEqual([(s["seq"], s["key_exact"]) for s in shown],
                         [(1, "proj|tool b"), (2, "proj|tool r"), (3, "proj|tool a")])


class TestLogArchive(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.logs = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def write(self, log: QueueEventLog, n: int) -> None:
        for i in range(n):
            log.event("tick", float(i), pad="x" * 200)

    def test_rotated_files_are_archived_compressed_instead_of_dropped(self) -> None:
        archive = LogArchive(self.logs, "q", 10**9)
        log = QueueEventLog(self.logs, "q", archive)
        with mock.patch.object(QueueEventLog, "_rotate_bytes", return_value=2048):
            self.write(log, 40)  # about 4 rotations
        archive.join()
        names = sorted(p.name for p in (self.logs / "archive").iterdir())
        self.assertTrue(names and all(n.startswith("queue-q.jsonl.") and n.endswith(".gz") for n in names), names)
        lines = list(rundata._lines(log_files(log.path, self.logs / "archive")))
        self.assertEqual([json.loads(ln)["t"] for ln in lines], [float(i) for i in range(40)])

    def test_appends_from_two_threads_never_rotate_at_once(self) -> None:
        """The dispatcher's tick and its sweep thread append to one log: a rotation (size check,
        replace) of one must not overlap the rotation or the write of the other, or both move the file
        and lines are lost."""
        log = QueueEventLog(self.logs, "q")
        log.event("tick", 0.0, pad="x" * 200)
        real_replace = os.replace
        active = peak = 0
        guard = threading.Lock()

        def slow_replace(src: Path, dst: Path) -> None:
            nonlocal active, peak
            with guard:
                active += 1
                peak = max(peak, active)
            time.sleep(0.2)
            real_replace(src, dst)
            with guard:
                active -= 1

        with mock.patch.object(QueueEventLog, "_rotate_bytes", return_value=100), \
                mock.patch("dasteam.queue.eventlog.os.replace", slow_replace):
            threads = [threading.Thread(target=log.event, args=("tick", float(i)), kwargs={"pad": "y" * 200})
                       for i in (1, 2)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        self.assertEqual(peak, 1, "two rotations moved the log at once")

    def test_without_an_archive_a_rotation_drops_the_oldest_file_as_before(self) -> None:
        log = QueueEventLog(self.logs, "q")
        with mock.patch.object(QueueEventLog, "_rotate_bytes", return_value=2048):
            self.write(log, 40)
        self.assertFalse((self.logs / "archive").exists())
        self.assertEqual(sorted(p.name for p in self.logs.iterdir()), ["queue-q.jsonl", "queue-q.jsonl.1"])

    def test_the_oldest_archived_files_go_past_the_bound(self) -> None:
        d = self.logs / "archive"
        d.mkdir()
        for stamp, name in [(1, "queue-q.jsonl"), (2, "queue-q-series.jsonl"), (3, "queue-q.jsonl"),
                            (4, "queue-other.jsonl")]:
            (d / f"{name}.{stamp}.gz").write_bytes(b"z" * 1000)
        (d / "queue-q.jsonl.5").write_bytes(b"{}\n" * 10)  # left plain by a crash
        (d / "queue-q.jsonl.5.gz.tmp").write_bytes(b"partial")
        archive = LogArchive(self.logs, "q", 2100)
        archive.kick()
        archive.join()
        self.assertEqual(sorted(p.name for p in d.iterdir()),
                         ["queue-other.jsonl.4.gz", "queue-q-series.jsonl.2.gz", "queue-q.jsonl.3.gz",
                          "queue-q.jsonl.5.gz"])
        self.assertEqual(gzip.decompress((d / "queue-q.jsonl.5.gz").read_bytes()), b"{}\n" * 10)


class TestTokens(unittest.TestCase):
    def test_key_exact_holds_the_first_eight_tokens(self) -> None:
        cmd = ["bash", "-c", "cd x && make -j8 t1 t2 t3 t4 t5 t6 t7 t8 /tmp/abc"]
        toks = normalize_cmd_tokens(cmd)
        self.assertEqual(toks, ["make", "-j8", "t1", "t2", "t3", "t4", "t5", "t6", "t7", "t8", "<tmp>"])
        exact, _ = normalize_cmd_keys(cmd, "/w/proj")
        self.assertEqual(exact, "proj|" + " ".join(toks[:8]))


if __name__ == "__main__":
    unittest.main()
