# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Timeouts in seconds of the queue's reference machine (`queue/speed.py`, docs/queue.md
"Timeouts per machine"): each machine scales them by its measured single-thread speed against the
reference's, never below 1 nor above 3; a machine's speed is the minimum of its measurements of 7
days on the same hardware, taken every 30 minutes; the effective timeout is fixed at placement and
recorded on the attempt; the stored speeds keep the factor defined while the reference is offline
and follow a machine through `rename-machine`; no reference named is today's behaviour."""

from __future__ import annotations

import dataclasses
import io
import json
import random
import sqlite3
import sys
import tempfile
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from typing import Any

from dasteam.config import QueueConfig, load_config, _merge_queue_cfg
from dasteam.daemon.monitor import EVENT_ALERT_TTL_MIN
from dasteam.platform import metrics
from dasteam.queue import cli as queue_cli, speed
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.manifest import validate_manifest
from dasteam.queue.runner import run_attempt
from dasteam.queue.scheduler import TIMEOUT_EXIT, expected_remaining_s
from dasteam.queue.worker import worker_state_key
from dasteam.rename_machine import config_owed
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.util import Conflict
from cluster import COORDINATOR, Cluster
from test_git_source import submit_commit

REF = "refhost"  # the reference machine: never online in these tests, only stored
DAY = 86400.0


class _Measured:
    """A worker's speed probe that has measured `bench_s` at `at` (`speed.SpeedProbe`)."""

    def __init__(self, bench_s: float, at: float) -> None:
        self._r = speed.Measurement(bench_s, at, "this machine")

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def result(self) -> speed.Measurement:
        return self._r


class FactorTests(unittest.TestCase):
    def test_factor_never_below_one_and_one_when_unknown(self) -> None:
        self.assertAlmostEqual(speed.factor_of(0.3, 0.2), 1.5)
        self.assertEqual(speed.factor_of(0.1, 0.2), 1.0)  # a faster machine keeps the timeout
        self.assertEqual(speed.factor_of(None, 0.2), 1.0)
        self.assertEqual(speed.factor_of(0.3, None), 1.0)
        table = speed.SpeedTable({REF: {"bench_s": 0.2, "at": 1.0}, "slow": {"bench_s": 0.3, "at": 1.0},
                                  "fast": {"bench_s": 0.1, "at": 1.0}})
        self.assertAlmostEqual(table.factor("slow", REF), 1.5)
        self.assertEqual(table.factor("fast", REF), 1.0)
        self.assertEqual(table.factor("slow", None), 1.0)  # no reference: today's behaviour
        self.assertEqual(table.factor("slow", "unmeasured"), 1.0)  # a reference never measured
        self.assertEqual(table.factor("new", REF), 1.0)  # a machine not measured yet

    def test_factor_is_capped_at_three(self) -> None:
        self.assertEqual(speed.factor_of(1.0, 0.2), 3.0)
        self.assertEqual(speed.factor_of(0.62, 0.2), 3.0)
        self.assertAlmostEqual(speed.factor_of(0.58, 0.2), 2.9)
        self.assertEqual(speed.factor_of(0.04, 0.2), 1.0)  # five times faster: still 1
        table = speed.SpeedTable({REF: {"bench_s": 0.2, "at": 1.0}, "slow": {"bench_s": 1.0, "at": 1.0}})
        self.assertEqual((table.factor("slow", REF), table.ratio("slow", REF)), (3.0, 5.0))

    def test_the_factors_of_our_machines_against_alo_dev2(self) -> None:
        """The config line that names the reference, and the speeds the workers measured: each
        machine's factor and the timeout of a 300 s shard placed there. A machine faster than the
        reference keeps the written timeout, and so does every machine without the line."""
        measured = {"alo-dev2": 0.2248, "adagio": 0.3527, "mto-dev5": 0.2621, "faster": 0.1800}
        workers = {m: {"bench_s": b, "bench_at": 10.0} for m, b in measured.items()}

        def placed(line: str) -> dict[str, speed.AttemptTimeout]:
            with tempfile.TemporaryDirectory() as td:
                home = Path(td) / "home"
                home.mkdir()
                (home / "config.toml").write_text(f"[queues.default]\n{line}\n", encoding="utf-8")
                cfg = load_config(home=home, allow_unsafe_fs=True)
                store = LocalStore(cfg)
                try:
                    disp = Dispatcher(store, cfg, queue_name="default")
                    disp._record_speeds(workers)
                    return {m: disp._attempt_timeout({"timeout_s": 300.0}, m) for m in measured}
                finally:
                    store.close()

        on = placed('timeout_reference = "alo-dev2"')
        self.assertEqual({m: t.factor for m, t in on.items()},
                         {"alo-dev2": 1.0, "adagio": 1.569, "mto-dev5": 1.1659, "faster": 1.0})
        self.assertEqual({m: t.effective_s for m, t in on.items()},
                         {"alo-dev2": 300.0, "adagio": 470.7, "mto-dev5": 349.8, "faster": 300.0})
        self.assertAlmostEqual(speed.factor_of(measured["adagio"], measured["alo-dev2"]), 1.56895, places=5)
        self.assertEqual(speed.factor_of(measured["faster"], measured["alo-dev2"]), 1.0)
        self.assertEqual({t.effective_s for t in placed("").values()}, {300.0})

    def test_attempt_timeout_words_and_planning(self) -> None:
        t = speed.AttemptTimeout.place("adagio", 900.0, 900.0, 600.0, 1.47, "moderato")
        self.assertEqual(t.words(), "timeout 900 s x1.47 = 1323 s on adagio")
        self.assertEqual((t.effective_s, t.prepare_s, t.planning_s()), (1323.0, 882.0, 1323.0))
        self.assertEqual(speed.AttemptTimeout.from_record(t.to_record()), t)
        low = speed.AttemptTimeout.place("fast", 900.0, 900.0, 600.0, 0.8, "moderato")
        self.assertEqual((low.factor, low.effective_s), (1.0, 900.0))  # never below 1
        undeclared = speed.AttemptTimeout.place("adagio", 1800.0, None, 600.0, 1.5, "moderato")
        self.assertEqual((undeclared.effective_s, undeclared.planning_s()), (2700.0, None))
        # The scheduler's deadline arithmetic takes the effective timeout of the attempt.
        row = {"attempt_timeout": t.to_record()}
        self.assertEqual(speed.planning_timeout_s(row, {"timeout_s": 900.0}), 1323.0)
        self.assertEqual(expected_remaining_s(1000.0, 5000.0, speed.planning_timeout_s(row, {"timeout_s": 900.0})),
                         323.0)
        # An attempt placed before the scaling (no record): its declared timeout, as before.
        self.assertEqual(speed.planning_timeout_s({"attempt_timeout": None}, {"timeout_s": 900.0}), 900.0)

    def test_measure_takes_the_fastest_run(self) -> None:
        # Load only adds to a run: the machine's speed is the minimum, not the median.
        totals = iter([0.30, 0.22, 0.27, 0.25, 0.29])
        with mock.patch.object(speed, "run_parts", lambda inputs=None: {"all": next(totals)}), \
                mock.patch.object(speed, "_inputs", lambda: {}):
            self.assertEqual(speed.measure(), 0.22)
        got = speed.run_parts()
        self.assertEqual(list(got), list(speed.PARTS))  # each part timed apart, for the control
        self.assertTrue(all(t > 0 for t in got.values()))

    def test_measure_is_cpu_seconds_and_short(self) -> None:
        t0 = time.monotonic()
        probe = speed.SpeedProbe()
        probe.start()
        got = probe.wait(30.0)
        probe.stop()
        self.assertIsNotNone(got)
        bench, at, _ = got
        self.assertGreater(bench, 0.0)
        self.assertLess(time.monotonic() - t0, 3.0 * 3)  # under 3 s on our machines; slack for a loaded host
        self.assertAlmostEqual(at, time.time(), delta=60.0)


class ProbeTests(unittest.TestCase):
    """The worker's probe measures at its start and every 30 minutes until it is stopped."""

    def test_measures_again_every_half_hour_until_stopped(self) -> None:
        now = [1000.0]
        benches = iter([0.455, 0.353, 0.401])
        rested: list[float] = []
        seen: list[speed.Measurement | None] = []

        def rest(interval_s: float) -> bool:  # the wait between two measurements, on a fake clock
            seen.append(probe.result())
            rested.append(interval_s)
            now[0] += interval_s
            return len(rested) == 3  # stopped during the third wait

        probe = speed.SpeedProbe(lambda: next(benches), clock=lambda: now[0], rest=rest)
        self.assertIsNone(probe.result())
        probe.start()
        probe._thread.join(30.0)
        self.assertFalse(probe._thread.is_alive())
        self.assertEqual(rested, [1800.0] * 3)
        self.assertEqual([(m.bench_s, m.at) for m in seen], [(0.455, 1000.0), (0.353, 2800.0), (0.401, 4600.0)])
        self.assertEqual({m.identity for m in seen}, {metrics.machine_identity()})

    def test_stop_ends_the_wait(self) -> None:
        probe = speed.SpeedProbe(lambda: 0.3)  # its own wait, of 30 minutes
        probe.start()
        self.assertEqual(probe.wait(30.0).bench_s, 0.3)
        self.assertTrue(probe._thread.is_alive())
        probe.stop()
        probe._thread.join(30.0)
        self.assertFalse(probe._thread.is_alive())

    def test_the_worker_stops_its_probe_and_publishes_the_hardware(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            cfg.queues["testq"] = QueueConfig(name="testq", git_root=str(Path(td) / "git"))
            store = LocalStore(cfg)
            try:
                with Cluster(store, cfg, Path(td), queue_name="testq") as c:
                    worker = c.workers[COORDINATOR]
                    worker._speed = speed.SpeedProbe(lambda: 0.3)
                    worker._speed.start()
                    worker._speed.wait(30.0)
                    published = []
                    tick = worker.tick
                    with mock.patch.object(worker, "tick", lambda: published.append(tick())), \
                            redirect_stderr(io.StringIO()):
                        worker.serve(once=True)
                    self.assertEqual((published[0]["bench_s"], published[0].get("bench_identity")),
                                     (0.3, metrics.machine_identity()))
                    worker._speed._thread.join(30.0)
                    self.assertFalse(worker._speed._thread.is_alive())
            finally:
                store.close()

    def test_identity_names_platform_cpus_and_model(self) -> None:
        with mock.patch.object(metrics, "platform_id", lambda: "Linux-x86_64"), \
                mock.patch.object(metrics.os, "cpu_count", lambda: 32):
            with mock.patch.object(metrics, "cpu_model", lambda: "A CPU"):
                self.assertEqual(metrics.machine_identity(), "Linux-x86_64, 32 CPUs, A CPU")
            with mock.patch.object(metrics, "cpu_model", lambda: None):  # Linux on arm64 names none
                self.assertEqual(metrics.machine_identity(), "Linux-x86_64, 32 CPUs")


class WindowTests(unittest.TestCase):
    """A machine's speed is the minimum of its measurements of the last 7 days."""

    def _table(self, *measured: tuple[float, float], identity: str | None = "hw") -> speed.SpeedTable:
        """The table after `measured` (days, bench_s) of the machine `m`, through its stored form."""
        table = speed.SpeedTable({})
        for day, bench in measured:
            table = table.with_measurement("m", speed.Measurement(bench, day * DAY, identity))
            table = speed.SpeedTable.from_record(json.loads(json.dumps(table.to_record())))
        return table

    def test_only_a_faster_measurement_moves_it(self) -> None:
        self.assertEqual(self._table((1.0, 0.353), (1.5, 0.455)).bench("m"), 0.353)
        self.assertEqual(self._table((1.0, 0.455), (1.5, 0.353)).bench("m"), 0.353)

    def test_a_minimum_expires_after_seven_days(self) -> None:
        early = ((0.0, 0.30), (3.0, 0.36), (4.0, 0.34), (5.0, 0.40))
        self.assertEqual(self._table(*early, (7.0, 0.45)).bench("m"), 0.30)  # exactly 7 days old: still in it
        self.assertEqual(self._table(*early, (8.0, 0.45)).bench("m"), 0.34)  # the best of the last 7 days
        self.assertEqual(self._table(*early, (30.0, 0.45)).bench("m"), 0.45)

    def test_it_is_the_exact_minimum_of_the_window(self) -> None:
        rng = random.Random(6282)
        half_hour = 1800.0
        table, taken, longest = speed.SpeedTable({}), [], 0
        for i in range(1000):  # three weeks, one measurement per 30 minutes
            at, bench = i * half_hour, round(0.35 + rng.random() * 0.1, 4)
            taken.append((at, bench))
            table = table.with_measurement("m", speed.Measurement(bench, at, "hw"))
            self.assertEqual(table.bench("m"), min(b for t, b in taken if t >= at - 7 * DAY))
            longest = max(longest, 1 + len(table.machines["m"].get("later", ())))
        self.assertLess(longest, 30)  # of the 337 measurements in the window

    def test_other_hardware_starts_anew(self) -> None:
        table = self._table((1.0, 0.30), (1.1, 0.35))
        same = table.with_measurement("m", speed.Measurement(0.45, 1.2 * DAY, "hw"))
        self.assertEqual(same.bench("m"), 0.30)
        other = table.with_measurement("m", speed.Measurement(0.45, 1.2 * DAY, "other hw"))
        self.assertEqual(dict(other.machines["m"]), {"bench_s": 0.45, "at": 1.2 * DAY, "identity": "other hw"})
        # A worker from before the identity publishes none: that is no change of the hardware.
        unknown = table.with_measurement("m", speed.Measurement(0.45, 1.2 * DAY, None))
        self.assertEqual((unknown.bench("m"), unknown.machines["m"]["identity"]), (0.30, "hw"))

    def test_an_entry_from_before_the_window_is_a_window_of_one(self) -> None:
        old = {"machines": {"m": {"bench_s": 0.30, "at": 1.0 * DAY}}, "reference": REF}
        table = speed.SpeedTable.from_record(old)
        self.assertEqual(table.to_record(), old)
        higher = table.with_measurement("m", speed.Measurement(0.45, 2.0 * DAY, "hw"))
        self.assertEqual((higher.bench("m"), higher.machines["m"]["identity"]), (0.30, "hw"))
        self.assertEqual(higher.with_measurement("m", speed.Measurement(0.46, 8.5 * DAY, "hw")).bench("m"), 0.45)


class ConfigTests(unittest.TestCase):
    def test_timeout_reference_parsed_and_absent_by_default(self) -> None:
        self.assertIsNone(QueueConfig().timeout_reference)
        self.assertEqual(_merge_queue_cfg("q", {"timeout_reference": " moderato "}).timeout_reference, "moderato")
        with self.assertRaisesRegex(ValueError, "timeout_reference must be a machine's name"):
            _merge_queue_cfg("q", {"timeout_reference": ""})

    def test_rename_owes_the_reference_line(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            home = Path(td) / "home"
            home.mkdir()
            (home / "config.toml").write_text('[queues.default]\ntimeout_reference = "old"\n', encoding="utf-8")
            cfg = load_config(home=home, allow_unsafe_fs=True)
            owed = config_owed(cfg, "old", "new", {})
            self.assertTrue(any("timeout_reference names 'old'" in o for o in owed), owed)
            self.assertEqual(config_owed(cfg, "other", "new", {}), [])


class StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _speeds(self, q: str = "default") -> speed.SpeedTable:
        return speed.SpeedTable.from_record(self.store.get_queue_meta(queue_name=q, key=speed.META_KEY))

    def test_rename_carries_bench_s_and_forget_drops_it(self) -> None:
        for q in ("default", "other"):
            self.store.set_queue_meta(queue_name=q, key=speed.META_KEY, value=speed.SpeedTable(
                {"adagio": {"bench_s": 0.36, "at": 5.0}, "moderato": {"bench_s": 0.25, "at": 6.0}},
                "adagio" if q == "other" else "moderato").to_record())
        self.store.set_queue_meta(queue_name="default", key=worker_state_key("adagio"), value={"t": 0.0})
        conn = self.store._connect()
        try:  # its worker stopped long ago
            conn.execute("UPDATE queue_meta SET updated_at = updated_at - 600 WHERE key LIKE 'worker:%'")
        finally:
            conn.close()
        got = self.store.rename_machine(old="adagio", new="largo", at=100.0)
        self.assertEqual(got["speed_of"], ["default", "other"])
        for q in ("default", "other"):
            self.assertEqual(dict(self._speeds(q).machines),
                             {"largo": {"bench_s": 0.36, "at": 5.0}, "moderato": {"bench_s": 0.25, "at": 6.0}})
        # The factor of the renamed machine, and of every machine against a renamed reference.
        self.assertAlmostEqual(self._speeds().factor("largo", "moderato"), 1.44)
        self.assertEqual((self._speeds().reference, self._speeds("other").reference), ("moderato", "largo"))
        # NEW with a measured speed of its own is refused, before anything changes.
        with self.assertRaisesRegex(Conflict, "'moderato' has a measured speed"):
            self.store.rename_machine(old="largo", new="moderato", at=200.0)
        self.assertIn("largo", self._speeds().machines)
        got = self.store.forget_machine(name="moderato")
        self.assertEqual((got["worker_keys_deleted"], got["speed_of"]), ([], ["default", "other"]))
        self.assertNotIn("moderato", self._speeds().machines)

    def test_rename_carries_the_window_and_the_hardware(self) -> None:
        entry = {"bench_s": 0.36, "at": 5.0, "later": [[6.0, 0.4], [7.0, 0.45]], "identity": "hw"}
        self.store.set_queue_meta(queue_name="default", key=speed.META_KEY,
                                  value=speed.SpeedTable({"adagio": entry}).to_record())
        self.store.set_queue_meta(queue_name="default", key=worker_state_key("adagio"), value={"t": 0.0})
        conn = self.store._connect()
        try:  # its worker stopped long ago
            conn.execute("UPDATE queue_meta SET updated_at = updated_at - 600 WHERE key LIKE 'worker:%'")
        finally:
            conn.close()
        self.store.rename_machine(old="adagio", new="largo", at=100.0)
        self.assertEqual(dict(self._speeds().machines), {"largo": entry})
        self.store.forget_machine(name="largo")
        self.assertEqual(dict(self._speeds().machines), {})

    def test_migration_52_to_53_adds_attempt_timeout(self) -> None:
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("ALTER TABLE shards DROP COLUMN attempt_timeout")
        conn.execute("PRAGMA user_version = 56")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        cols = {r["name"] for r in self.store.query_sql("PRAGMA table_info(shards)")}
        self.assertIn("attempt_timeout", cols)


class RecordSpeedsTests(unittest.TestCase):
    """The dispatcher keeps each machine's speed in the store and alerts once when it moves."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name) / "home", allow_unsafe_fs=True)
        self.cfg.queues["default"] = QueueConfig(name="default", timeout_reference=REF)
        self.store = LocalStore(self.cfg)
        self.disp = Dispatcher(self.store, self.cfg, queue_name="default")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _speeds_stored(self) -> speed.SpeedTable:
        return speed.SpeedTable.from_record(self.store.get_queue_meta(queue_name="default", key=speed.META_KEY))

    def _alerts(self) -> list[dict[str, Any]]:
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == speed.ALERT_KIND]

    def _record(self, bench: float, day: float, identity: str = "hw") -> None:
        self.disp._record_speeds({"adagio": {"bench_s": bench, "bench_at": day * DAY, "bench_identity": identity},
                                  "old": {"t": 1.0}})

    def test_the_minimum_is_stored_and_a_large_move_of_it_alerts_once(self) -> None:
        self.store.set_queue_meta(queue_name="default", key=speed.META_KEY, value=speed.SpeedTable(
            {REF: {"bench_s": 0.2, "at": 1.0}}).to_record())
        self._record(0.40, 1.0)  # a start under load
        self.assertAlmostEqual(self.disp._speeds.factor("adagio", REF), 2.0)
        self.assertEqual(self._speeds_stored().reference, REF)  # `queue workers` shows it on any machine
        self.assertEqual(self._alerts(), [])  # a first measurement is no change
        self._record(0.60, 1.1)  # +50%: load, not the machine
        self.assertEqual((self.disp._speeds.bench("adagio"), self._alerts()), (0.40, []))
        self._record(0.36, 1.2)  # -10%: recorded, no alert
        self.assertEqual((self.disp._speeds.bench("adagio"), self._alerts()), (0.36, []))
        self._record(0.30, 1.3)  # -17%
        [alert] = self._alerts()
        self.assertIn("machine adagio: single-thread time, the minimum of 7 days, moved -17% "
                      "(bench 0.360 s -> 0.300 s)", alert["detail"])
        self.assertIn("timeout factor x1.80 -> x1.50 against refhost", alert["detail"])
        self._record(0.30, 1.3)  # the same state again
        self._record(0.10, 1.25)  # measured earlier: ignored
        self._record(0.60, 1.4)
        [again] = self._alerts()
        self.assertEqual((again["id"], again["detail"]), (alert["id"], alert["detail"]))
        self.assertEqual(self._speeds_stored().bench("adagio"), 0.30)
        self.assertIn(speed.ALERT_KIND, EVENT_ALERT_TTL_MIN)  # it resolves itself

    def test_other_hardware_replaces_the_minimum_and_alerts(self) -> None:
        self._record(0.30, 1.0)
        self._record(0.40, 1.05)
        self.assertEqual((self._speeds_stored().bench("adagio"), self._alerts()), (0.30, []))
        self._record(0.40, 1.1, identity="other hw")
        self.assertEqual(self._speeds_stored().bench("adagio"), 0.40)
        [alert] = self._alerts()
        self.assertIn("moved +33%", alert["detail"])

    def test_an_expired_minimum_gives_way_to_the_best_of_the_last_seven_days(self) -> None:
        for day, bench, stored in ((0.0, 0.30, 0.30), (4.0, 0.34, 0.30), (7.0, 0.45, 0.30), (8.0, 0.45, 0.34)):
            self._record(bench, day)
            self.assertEqual(self._speeds_stored().bench("adagio"), stored)

    def _workers(self) -> str:
        out = io.StringIO()
        with redirect_stdout(out):
            queue_cli.cmd_workers(args=SimpleNamespace(json=False), bg=None, config=self.cfg, qcfg=QueueConfig(),
                                  queue_name="default", store=self.store)
        return out.getvalue()

    def test_queue_workers_shows_the_minimum_and_a_capped_factor(self) -> None:
        self.store.set_queue_meta(queue_name="default", key=speed.META_KEY, value=speed.SpeedTable(
            {REF: {"bench_s": 0.2, "at": 1.0}}).to_record())
        for at, bench, shown in ((10.0, 1.0, "bench=1.000s x3.00 (cap; bench is 5.0x)"),
                                 (20.0, 0.3, "bench=0.300s x1.50 run="),
                                 (30.0, 0.4, "bench=0.300s x1.50 run=")):  # the minimum, not the last
            state = {"t": time.time(), "bench_s": bench, "bench_at": at, "bench_identity": "hw"}
            self.store.set_queue_meta(queue_name="default", key=worker_state_key("adagio"), value=state)
            self.disp._record_speeds({"adagio": state})
            self.assertIn(shown, self._workers())
        self.assertEqual(self.disp._attempt_timeout({"timeout_s": 100.0}, "adagio").effective_s, 150.0)

    def test_queue_workers_shows_bench_and_factor(self) -> None:
        self.store.set_queue_meta(queue_name="default", key=speed.META_KEY, value=speed.SpeedTable(
            {REF: {"bench_s": 0.2, "at": 1.0}}).to_record())
        state = {"t": time.time(), "bench_s": 0.3, "bench_at": 10.0}
        self.store.set_queue_meta(queue_name="default", key=worker_state_key("adagio"), value=state)
        self.disp._record_speeds({"adagio": state})
        shown = self._workers()
        self.assertIn("timeouts in seconds of refhost (bench 0.200s)", shown)
        self.assertIn("bench=0.300s x1.50", shown)

    def test_reference_offline_keeps_its_stored_speed(self) -> None:
        self.disp._record_speeds({REF: {"bench_s": 0.2, "bench_at": 1.0}, "adagio": {"bench_s": 0.3, "bench_at": 1.0}})
        self.disp._record_speeds({"adagio": {"bench_s": 0.3, "bench_at": 1.0}})  # the reference's worker is gone
        t = self.disp._attempt_timeout({"timeout_s": 100.0}, "adagio")
        self.assertEqual((t.factor, t.effective_s, t.reference), (1.5, 150.0, REF))


def _run_spec(root: Path, timeout: speed.AttemptTimeout | None, timeout_s: float, command: str) -> Path:
    spec = {"token": "t", "claim_path": str(root / "claim"), "receipt_path": str(root / "receipt"),
            "log_path": str(root / "log"), "cmd": [sys.executable, "-c", command], "cwd": str(root),
            "cores": 1, "unit": {}, "timeout_s": timeout_s}
    if timeout is not None:
        spec["timeout"] = timeout.to_record()
    p = root / "token"
    p.write_text(json.dumps(spec), encoding="utf-8")
    return p


class ShowTests(unittest.TestCase):
    """`queue show` prints the timeout only when it was scaled or ended the attempt (invariant 5)."""

    def _brief(self, factor: float, state: str, exit_code: int | None) -> str:
        t = speed.AttemptTimeout.place("adagio", 900.0, 900.0, 600.0, factor, REF)
        job = {"id": "j", "state": "running", "label": "l", "who": "w", "prio": "medium", "created_at": time.time(),
               "manifest": {}, "shards": [
            {"shard_id": "s", "state": state, "exit_code": exit_code, "attempts": 1, "peak_gib": None,
             "wall_s": None, "attempt_timeout": t.to_record()}]}
        return queue_cli._format_job_brief(job, long_step_s=300.0, names=queue_cli.MachineNames())

    def test_factor_one_prints_nothing_more(self) -> None:
        self.assertNotIn("timeout", self._brief(1.0, "running", None))
        self.assertEqual(queue_cli._timeout_words({"state": "done", "exit_code": 0, "attempt_timeout":
                         speed.AttemptTimeout.place("m", 9.0, 9.0, 6.0, 1.0, None).to_record()}), "")

    def test_a_scaled_or_timed_out_attempt_prints_its_timeout(self) -> None:
        self.assertIn("    timeout 900 s x1.47 = 1323 s on adagio", self._brief(1.47, "running", None))
        self.assertIn("    timed out: timeout 900 s x1.00 = 900 s on adagio",
                      self._brief(1.0, "failed", TIMEOUT_EXIT))


class RunnerTests(unittest.TestCase):
    def test_timeout_kill_names_both_numbers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            t = speed.AttemptTimeout.place("adagio", 0.4, 0.4, 600.0, 1.5, "moderato")
            self.assertEqual(run_attempt(_run_spec(root, t, t.effective_s, "import time; time.sleep(10)")), 0)
            receipt = json.loads((root / "receipt").read_text())
            self.assertEqual((receipt["exit_code"], receipt["timed_out"]), (TIMEOUT_EXIT, True))
            self.assertRegex((root / "log").read_text(),
                             r"dasteam timeout: killed after \d+ s: timeout 0.4 s x1.50 = 0.6 s on adagio\n")

    def test_a_spec_without_the_scaling_still_runs(self) -> None:
        # A run spec of a dispatcher from before the scaling (ruling 9: old keys keep working).
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            self.assertEqual(run_attempt(_run_spec(root, None, 0.4, "import time; time.sleep(10)")), 0)
            self.assertEqual(json.loads((root / "receipt").read_text())["exit_code"], TIMEOUT_EXIT)
            self.assertRegex((root / "log").read_text(), r"dasteam timeout: killed after \d+ s: timeout 0.4 s\n")


# The shard: prints a mark after PAST_T seconds, past its timeout T in reference seconds and
# before 1.5 T, then sleeps on.
T = 4.0
PAST_T = 4.8
SHARD = f"import time; print('started', flush=True); time.sleep({PAST_T}); print('past T', flush=True); time.sleep(60)"


class EndToEndTests(unittest.TestCase):
    """A shard with timeout T on a machine of factor 1.5 is not killed at T and is killed at 1.5 T;
    without a reference the same shard is killed at T, as before."""

    def _run(self, reference: str | None) -> tuple[dict[str, Any], str, list[dict[str, Any]], str]:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "ws"
            ws.mkdir()
            cfg = load_config(home=Path(td) / "home", allow_unsafe_fs=True)
            cfg.queues["testq"] = QueueConfig(name="testq", git_root=str(Path(td) / "git"), mem_reserve_gib=0.0,
                                              mem_kill_gib=0.0, timeout_reference=reference)
            store = LocalStore(cfg)
            try:
                # The reference's speed is stored (its worker is offline); the coordinator's build
                # server measured 1.5 times its time.
                store.set_queue_meta(queue_name="testq", key=speed.META_KEY,
                                     value=speed.SpeedTable({REF: {"bench_s": 0.2, "at": 1.0}}).to_record())
                shard = {"after": [], "id": "s", "kind": "task", "cmd": [sys.executable, "-c", SHARD],
                         "cores": 1, "expected_s": 1.0, "timeout_s": T}
                m, _ = validate_manifest({"version": 2, "workspace": str(ws), "shards": [shard]},
                                         queue_cfg=cfg.queue_config("testq"))
                submit_commit(store, Path(td) / "git", job_id="job-t", queue_name="testq", who="Alice",
                              team="default", prio="medium", label="t", manifest=m)
                with Cluster(store, cfg, Path(td), queue_name="testq") as c:
                    c.workers[COORDINATOR]._speed = _Measured(0.3, time.time())
                    c.tick_workers()  # it publishes its speed before the shard is placed
                    t0 = time.monotonic()
                    [job] = c.run("job-t", timeout_s=60.0)
                    ran = time.monotonic() - t0
                    end = c.events("end")
                sh = job["shards"][0]
                log = queue_cli.attempt_files.log_text(store, "job-t", sh) or ""
                out = io.StringIO()
                with redirect_stdout(out):
                    queue_cli.cmd_show(args=SimpleNamespace(target="job-t", json=False, full=False, tail=8),
                                       bg=None, config=cfg, qcfg=cfg.queue_config("testq"), queue_name="testq",
                                       store=store)
                self.assertGreater(ran, sh["wall_s"] - 1.0)
                return sh, log, end, out.getvalue()
            finally:
                store.close()

    def test_factor_one_and_a_half_kills_at_one_and_a_half_t_not_at_t(self) -> None:
        sh, log, [end], shown = self._run(REF)
        self.assertEqual(sh["exit_code"], TIMEOUT_EXIT)
        self.assertIn("past T", log)  # not killed at T
        self.assertGreaterEqual(sh["wall_s"], 1.5 * T)  # killed at 1.5 T
        rec = speed.AttemptTimeout.from_record(sh["attempt_timeout"])
        self.assertEqual((rec.machine, rec.base_s, rec.factor, rec.effective_s, rec.reference),
                         (COORDINATOR, T, 1.5, 1.5 * T, REF))
        words = f"timeout 4 s x1.50 = 6 s on {COORDINATOR}"
        self.assertRegex(log, rf"dasteam timeout: killed after [67] s: {words}")
        self.assertIn(f"timed out: {words}", shown)
        self.assertEqual(end["timeout"], sh["attempt_timeout"])

    def test_no_reference_is_todays_behaviour(self) -> None:
        sh, log, [end], shown = self._run(None)
        self.assertEqual(sh["exit_code"], TIMEOUT_EXIT)
        self.assertNotIn("past T", log)  # killed at T
        self.assertRegex(log, rf"dasteam timeout: killed after [45] s: timeout 4 s x1.00 = 4 s on {COORDINATOR}")
        rec = speed.AttemptTimeout.from_record(sh["attempt_timeout"])
        self.assertEqual((rec.factor, rec.effective_s, rec.reference), (1.0, T, None))
        self.assertIn(f"timed out: timeout 4 s x1.00 = 4 s on {COORDINATOR}", shown)


if __name__ == "__main__":
    unittest.main()
