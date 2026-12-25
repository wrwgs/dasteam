# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The history of finished runs is kept from tick to tick (`Dispatcher._current_history`,
`History.advance`): after any appends, a window that moves, deletions, changes and runs recorded out
of order it equals a history built from the whole window, and a tick reads only the runs recorded
since the last one, all of them again only when the store shows a run deleted or changed, a run is
recorded before one already held, or the window's start goes back."""

from __future__ import annotations

import contextlib
import io
import random
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.platform.metrics import HostMetrics
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.predictor import default_estimate
from dasteam.queue.scheduler import History, default_plan_estimate
from dasteam.store.db import LocalStore

QUEUE = "default"
DAY = 86400.0
WINDOW_S = 7 * DAY  # the window of runs the queue estimates from


def metrics() -> HostMetrics:
    return HostMetrics(
        cores_total=4, cores_effective=4.0, cpu_busy_pct=5.0, cpu_idle_pct=95.0,
        runq=1, mem_total_gib=64.0, mem_avail_gib=40.0, mem_used_gib=24.0, swap_total_gib=0.0,
        swap_used_gib=0.0, swap_out_mib_s=0.0, pressure_level="normal", boot_id="test-boot",
        is_container=False, mem_slab_gib=0.0, mem_headroom_gib=1.6,
    )


class Setup:
    """A dispatcher on a fresh home whose store counts the history rows each read returns."""

    def __init__(self, root: Path) -> None:
        self.cfg = load_config(home=root / "home", allow_unsafe_fs=True)
        self.cfg.queues[QUEUE] = QueueConfig(name=QUEUE)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name=QUEUE)
        self.read = 0  # history rows the store returned since the last `take_read()`
        for name in ("load_shard_history", "shard_history_after"):
            fn = getattr(self.store, name, None)
            if fn is not None:
                setattr(self.store, name, self._counting(fn))

    def _counting(self, fn: Any) -> Any:
        def counted(**kw: Any) -> Any:
            got = fn(**kw)
            self.read += len(got["rows"] if isinstance(got, dict) else got)
            return got
        return counted

    def take_read(self) -> int:
        n, self.read = self.read, 0
        return n

    def record(self, rng: random.Random, t: float, queue: str = QUEUE) -> None:
        self.store.record_shard_history(
            queue_name=queue, key_exact=f"c{rng.randrange(8)}", key_family=f"f{rng.randrange(3)}",
            anon_gib=rng.uniform(0.1, 8.0), mean_cores=rng.uniform(0.0, 4.0), wall_s=rng.uniform(0.5, 300.0),
            exit_code=rng.choice((0, 0, 0, 1, 3)), recorded_at=t,
            mean_gib=rng.choice((None, rng.uniform(0.1, 4.0))))

    def sql(self, statement: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        conn = sqlite3.connect(str(self.store.db_path))
        conn.row_factory = sqlite3.Row
        try:
            with conn:
                return conn.execute(statement, params).fetchall()
        finally:
            conn.close()

    def change(self, statement: str, params: tuple[Any, ...] = ()) -> int:
        """Run a DELETE or UPDATE outside the store, as an operator would; how many rows it hit."""
        conn = sqlite3.connect(str(self.store.db_path))
        try:
            with conn:
                return conn.execute(statement, params).rowcount
        finally:
            conn.close()

    def rebuilt(self, now: float) -> History:
        """The history of the window before `now` built from the whole of it, as a rebuild reads it."""
        return History([dict(r) for r in self.sql(
            "SELECT * FROM shard_history WHERE queue_name = ? AND recorded_at >= ? ORDER BY recorded_at, id",
            (QUEUE, now - WINDOW_S))])

    def tick(self) -> None:
        with contextlib.redirect_stderr(io.StringIO()):
            self.disp.tick()

    def close(self) -> None:
        self.disp._release_lock()
        self.disp.estimator.switch.close()
        self.store.close()


def same(test: unittest.TestCase, got: History, want: History, what: str) -> None:
    """Equal rows in the same order, per command and per family, and equal estimates: the plan's
    (`default_plan_estimate`), the predictor's input (`default_estimate`) and every History answer
    they and the dispatcher use, for every command and family."""
    test.assertEqual(got.rows, want.rows, what)
    test.assertEqual(got._by_exact, want._by_exact, what)
    test.assertEqual(got._by_family, want._by_family, what)
    for e in [f"c{i}" for i in range(8)]:
        for f in [f"f{i}" for i in range(3)]:
            spec = {"key_exact": e, "key_family": f, "expected_s": 60.0, "cores": 1.0}
            for declared in (None, 2.0):
                spec = {**spec, "mem_gib": declared}
                test.assertEqual(default_plan_estimate(got, spec), default_plan_estimate(want, spec), what)
                test.assertEqual(default_estimate(got, spec), default_estimate(want, spec), what)
            test.assertEqual(got.inputs_version(e, f), want.inputs_version(e, f), what)
            test.assertEqual(got.shard_estimate(spec), want.shard_estimate(spec), what)
            test.assertEqual(got.mem_profile_gib(e, f), want.mem_profile_gib(e, f), what)
            test.assertEqual(got.mem_peak_gib(e, f), want.mem_peak_gib(e, f), what)
            test.assertEqual(got.mem_mean_gib(e, f), want.mem_mean_gib(e, f), what)
            test.assertEqual(got.standard_s(e, f), want.standard_s(e, f), what)
            test.assertEqual(got.standard_cpu_s(e, f), want.standard_cpu_s(e, f), what)


class TestKeptHistory(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.s = Setup(Path(self._tmp.name))

    def tearDown(self) -> None:
        self.s.close()
        self._tmp.cleanup()

    def test_kept_history_equals_a_rebuild_and_reads_only_new_runs(self) -> None:
        """Random appends (also of another queue) over 80 ticks a day apart, so the 7-day window
        moves; between ticks at random a retention delete, a deleted or changed row, a run recorded
        before the last one held, or a clock set back. After every tick the kept history equals the
        rebuilt one; a tick reads the k runs recorded since the last, the whole window only after a
        deletion, change, out-of-order run or clock set back."""
        s, rng = self.s, random.Random(2666)
        now = 1.0e9
        s.disp._current_history(now)
        s.take_read()
        rebuilds = appends = 0
        for i in range(80):
            seen = s.sql("SELECT COALESCE(MAX(id), 0) AS m FROM shard_history")[0]["m"]
            held = s.disp._history.rows[-1]["recorded_at"] if s.disp._history.rows else None
            k = rng.randrange(6)
            for t in sorted(rng.uniform(now, now + DAY) for _ in range(k)):
                s.record(rng, t)
            if rng.random() < 0.3:
                s.record(rng, now + DAY / 2, queue="other")
            now += DAY
            event = rng.choices(["none", "retention", "delete", "change", "late", "clock"],
                                [10, 1, 1, 1, 1, 1])[0]
            changed = 0  # rows a deletion or change hit
            if event == "retention":
                changed = s.change("DELETE FROM shard_history WHERE recorded_at < ?", (now - 3 * DAY,))
            elif event == "delete":
                changed = s.change("DELETE FROM shard_history WHERE id = "
                                   "(SELECT MAX(id) FROM shard_history WHERE queue_name = ?)", (QUEUE,))
            elif event == "change":
                changed = s.change("UPDATE shard_history SET wall_s = wall_s + 1 "
                                   "WHERE id = (SELECT MIN(id) FROM shard_history)")
            elif event == "late":
                s.record(rng, now - rng.uniform(2 * DAY, 4 * DAY))
            elif event == "clock":
                now -= 1.5 * DAY  # half a day before the last tick
            # The runs recorded since the last tick, in the window, by id; out of order when one is
            # recorded before the one before it (the last held first).
            new = [r["recorded_at"] for r in s.sql(
                "SELECT recorded_at FROM shard_history WHERE id > ? AND queue_name = ? AND recorded_at >= ? ORDER BY id",
                (seen, QUEUE, now - WINDOW_S))]
            seq = ([held] if held is not None else []) + new
            late = any(b < a for a, b in zip(seq, seq[1:]))
            want = s.rebuilt(now)
            got = s.disp._current_history(now)
            same(self, got, want, f"tick {i} after {event}")
            read = s.take_read()
            if changed or event == "clock":
                self.assertEqual(read, len(want.rows), f"tick {i}: {event} rebuilds from the whole window")
                rebuilds += 1
            elif late:
                self.assertEqual(read, len(new) + len(want.rows), f"tick {i}: a late run rebuilds from the whole window")
                rebuilds += 1
            else:
                self.assertEqual(read, len(new), f"tick {i}: {event}: reads only the {len(new)} new runs")
                appends += 1
        self.assertGreater(appends, 40)
        self.assertGreater(rebuilds, 5)

    def test_a_tick_reads_only_the_runs_recorded_since_the_last(self) -> None:
        """Real ticks over 2000 runs: the first reads them all, the next ones only the runs
        recorded since; a deleted run makes the next tick read the whole window again."""
        s, rng = self.s, random.Random(1)
        now = time.time()
        for j in range(2000):
            s.record(rng, now - 6 * DAY + j * 100.0)
        s.tick()
        self.assertEqual(s.take_read(), 2000)
        for k in (0, 1, 5):
            for _ in range(k):
                s.record(rng, time.time())
            s.tick()
            self.assertEqual(s.take_read(), k)
        s.tick()
        self.assertEqual(s.take_read(), 0)
        s.sql("DELETE FROM shard_history WHERE id = 7")
        s.tick()
        self.assertEqual(s.take_read(), 2005)
        same(self, s.disp._current_history(time.time()), s.rebuilt(time.time()), "after the deletion")

    def test_the_whole_window_is_read_by_id_and_not_sorted_by_the_store(self) -> None:
        """The first tick of a dispatcher reads the whole window. Through an index by family it reads
        a page at a random place for almost each run (112,300 page reads for 270,000 runs, 26,900 by
        id). So no statement that returns runs goes by another index or makes the store sort them."""
        s, rng = self.s, random.Random(2)
        now = time.time()
        for j in range(300):
            s.record(rng, now - 9 * DAY + j * 2500.0, queue=QUEUE if j % 5 else "other")
        s.record(rng, now - 2 * DAY)  # a late one, and two recorded at one time
        s.record(rng, now - 2 * DAY)
        want = [r for r in map(dict, s.sql("SELECT * FROM shard_history ORDER BY recorded_at, id"))
                if r["queue_name"] == QUEUE and r["recorded_at"] >= now - WINDOW_S]
        self.assertTrue(150 < len(want) < 240)
        asked: list[str] = []
        connect = s.store._connect

        def traced(**kw: Any) -> sqlite3.Connection:
            conn = connect(**kw)
            conn.set_trace_callback(asked.append)
            return conn

        with mock.patch.object(s.store, "_connect", traced), mock.patch("dasteam.store.queue.now_ts", return_value=now):
            self.assertEqual(s.store.shard_history_after(queue_name=QUEUE, cutoff=now - WINDOW_S)["rows"], want)
            self.assertEqual(s.store.load_shard_history(queue_name=QUEUE), want)
            self.assertEqual(s.store.load_shard_history(queue_name="no such queue"), [])
        reads = [q for q in asked if q.split()[:2] == ["SELECT", "*"]]
        self.assertGreaterEqual(len(reads), 2)
        for q in reads:
            plan = [r["detail"] for r in s.sql("EXPLAIN QUERY PLAN " + q)]
            self.assertEqual(len(plan), 1, plan)
            self.assertIn("USING INTEGER PRIMARY KEY", plan[0])


class TestAdvance(unittest.TestCase):
    def row(self, t: float, e: str = "c0", f: str = "f0", peak: float = 1.0) -> dict[str, Any]:
        return {"key_exact": e, "key_family": f, "anon_gib": peak, "mean_gib": None, "mean_cores": 1.0,
                "wall_s": 10.0, "exit_code": 0, "recorded_at": t}

    def test_a_run_recorded_before_one_held_is_refused_without_a_change(self) -> None:
        h = History([self.row(10.0), self.row(20.0, "c1")])
        before = (list(h.rows), {k: list(v) for k, v in h._by_exact.items()})
        self.assertFalse(h.advance([self.row(25.0), self.row(15.0)], cutoff=12.0))
        self.assertEqual((h.rows, h._by_exact), before)
        self.assertTrue(h.advance([self.row(20.0, "c2"), self.row(30.0)], cutoff=12.0))
        same(self, h, History([self.row(20.0, "c1"), self.row(20.0, "c2"), self.row(30.0)]), "advanced")

    def test_global_memory_samples_are_reused_and_invalidated_by_advance(self) -> None:
        h = History([self.row(float(i)) for i in range(20)])
        with mock.patch.object(h, "_typical_row", wraps=h._typical_row) as typical:
            self.assertEqual(h.mem_profile_gib("cold", "cold-f")[0], 1.0)
            self.assertEqual(typical.call_count, 20)
            h.mem_profile_gib("other-cold", "other-f")
            self.assertEqual(typical.call_count, 20)
        self.assertEqual(h.mem_bound_gib("cold", "cold-f"), (2.0, "global-p95"))

        self.assertTrue(h.advance([self.row(float(20 + i), peak=10.0) for i in range(20)], cutoff=0.0))
        self.assertEqual(h.mem_profile_gib("cold", "cold-f")[0], 10.0)
        self.assertEqual(h.mem_profile_gib("cold", "cold-f")[2], "global-dist")
        self.assertEqual(h.mem_bound_gib("cold", "cold-f"), (10.0, "global-p95"))
        self.assertEqual(h.mem_profile_gib("cold", "cold-f"), History(h.rows).mem_profile_gib("cold", "cold-f"))


if __name__ == "__main__":
    unittest.main()
