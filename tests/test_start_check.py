# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The monitor's `start_without_build` alert (docs/monitor.md, "Starts without their builds"): a start
on a machine that lacked a build its shard needs is found in the event log, once, whatever let it
through; one whose builds were there is not, however they came there."""

from __future__ import annotations

import io
import json
import os
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.config import QueueConfig, load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.queue import start_check
from dasteam.queue.dispatcher import Dispatcher
from dasteam.queue.eventlog import QueueEventLog
from dasteam.queue.scheduler import instance_id
from dasteam.store.db import LocalStore
from dasteam.util import now_ts

from test_host_trees import TempDirCase
from test_shard_placement import _spec
from test_start_guard import HOST, StartCase, _row


def _monitor(store: LocalStore) -> TeamMonitor:
    """A monitor whose start alerts go to team `ops`, whose manager is `Operator`."""
    store.create_topic("ops")
    store.create_topic("other")
    store.join_session(session_id="o", agent="Operator", topics=["ops"], role="manager")
    store.join_session(session_id="x", agent="Other", topics=["other"], role="manager")
    store.config.monitor.update(disk_alert_gib=0, start_check_topic="ops")
    return TeamMonitor(store, store.config, mem_alert_gib=0.0, stall_s=0)


def _alerts(store: LocalStore) -> list[dict[str, Any]]:
    return [a for a in store.list_alerts(open_only=False) if a["kind"] == start_check.KIND]


def _mail(store: LocalStore) -> list[dict[str, Any]]:
    return [m for m in store.recent_messages(topics=["ops", "other"]) if f"[monitor:{start_check.KIND}]" in m["subject"]]


class TestUnguardedStarts(StartCase):
    """Real starts, by a dispatcher whose refusal is off and whose plan takes a build for no time."""

    def setUp(self) -> None:
        super().setUp()
        self.flag.touch()  # a build ends at once
        self.monitor = _monitor(self.store)
        self.c.tick()
        self.monitor.check_once()  # the mark
        self.enterContext(mock.patch.object(start_check, "SETTLE_S", 0.0))
        self.enterContext(mock.patch.object(Dispatcher, "_refuses_start", lambda *_a: False))

    def test_a_build_asked_for_in_the_tick_of_the_start(self) -> None:
        self._submit([self._build(), self._test("T0", "B"), self._test("T1", "B")], {"B": "done"},
                     [_row("B", self.c.coordinator, "done")])
        self._tick(self._no_time())
        self.assertEqual(self._started(), [("T0", HOST), ("T1", HOST)])
        [ask] = self.c.events("host_build")
        self.assertEqual((ask["shard"], ask["t"]), (instance_id("B", HOST), self.c.events("start")[0]["t"]))

        self.monitor.check_once()
        [alert] = _alerts(self.store)
        self.assertIn("2 shard starts", alert["detail"])
        [mail] = _mail(self.store)
        self.assertEqual(mail["to"], ["Operator"])
        body = self.store.read_messages([mail["id"]])[0]["body"]
        self.assertRegex(body, rf"- j/T0 \(alice\) on {HOST}, .*: B pending; result: running\n- j/T1 ")

    def test_a_build_start(self) -> None:
        # A second build after B, whose own run is planned on the host that lacks B.
        self._submit([self._build(), self._build("C", after=["B"])], {"B": "done"},
                     [_row("B", self.c.coordinator, "done")])
        self._tick(self._no_time())
        self.assertEqual(self._started(), [("C", HOST)])
        self.monitor.check_once()
        [alert] = _alerts(self.store)
        self.assertIn(f"the first j/C on {HOST}", alert["detail"])

    def test_a_build_made_there_first(self) -> None:
        self._submit([self._build(), self._test("T", "B")], {"B": "done"}, [_row("B", self.c.coordinator, "done")])
        self.c.run("j")
        self.assertEqual(self._started(), [(instance_id("B", HOST), HOST), ("T", HOST)])
        self.monitor.check_once()
        self.assertEqual(_alerts(self.store), [])


class TestStartCheck(TempDirCase):
    """Starts written to the log as the dispatcher writes them, against the store's rows."""

    T = 1_800_000_000.0

    def setUp(self) -> None:
        super().setUp()
        cfg = load_config(home=self.tmp / "home", allow_unsafe_fs=True)
        cfg.queues["default"] = QueueConfig()
        self.store = LocalStore(cfg)
        self.addCleanup(self.store.close)
        self.monitor = _monitor(self.store)
        self.log = QueueEventLog(self.store.config.logs_dir, "default")
        self.log.event("tick", self.T - 100)
        self._pass(self.T)

    def _pass(self, now: float) -> str:
        """One pass at `now` of the check alone; what it printed."""
        err = io.StringIO()
        with redirect_stderr(err):
            self.monitor._check_starts(now)
        return err.getvalue()

    def _job(self, *specs: dict[str, Any], rows: list[dict[str, Any]] | None = None, **ended: tuple[str, float]) -> None:
        """Job `j`, whose shards `ended` in a state at a time."""
        manifest = {"workspace": str(self.tmp), "shards": list(specs or [_spec("B", kind="build"), _spec("T", after=["B"])])}
        self.store.submit_job(job_id="j", queue_name="default", who="alice", team="default", prio="medium", label="j",
                              manifest=manifest)
        self.store.update_job_state(job_id="j", state="running", build_hosts=rows or [],
                                    shards=[{"shard_id": s, "state": st, "ended_at": t} for s, (st, t) in ended.items()])

    def _start(self, shard: str, t: float, **kw: Any) -> None:
        self.log.event("start", t, **{"job": "j", "shard": shard, "attempt": 1, "who": "alice", "worker": "h", **kw})

    def _found(self) -> list[tuple[str, dict[str, str]]]:
        """The starts found and not reported yet."""
        state = self.store.get_queue_meta("default", start_check.META_KEY)
        return [(f["shard"], f["missing"]) for f in state.get("found") or []]

    def test_a_build_absent_on_the_host(self) -> None:
        self._job(rows=[_row("B", "g", "done")], B=("done", self.T))
        self._start("T", self.T + 1)
        self._pass(self.T + 2)
        self.assertEqual(self._found(), [("T", {"B": "not asked for there"})])

    def test_a_build_done_after_the_start(self) -> None:
        self._job(rows=[{**_row("B", "h", "done"), "ended_at": self.T + 15}], B=("done", self.T))
        self._start("T", self.T + 1)
        self._pass(self.T + 20)
        self.assertEqual(self._found(), [("T", {"B": "done 14s after the start"})])

    def test_each_way_a_build_is_there(self) -> None:
        iid = instance_id("B", "h")
        for i, row in enumerate((_row("B", "h", "done"), _row("B", "h", "done", iid), _row("B", "h", "done", iid, "fetch:g"),
                                 _row("B", "h", "done", via="key"))):
            with self.subTest(row=row):
                # Done in the tick of the start, whose time the log rounds.
                self._reset([{**row, "ended_at": self.T + i + 0.0004}])
                self._start("T", self.T + i + 0.0004)
                self._pass(self.T + i)
                self.assertEqual(self._found(), [])

    def _reset(self, rows: list[dict[str, Any]]) -> None:
        if self.store.get_job("j") is None:
            self._job(B=("done", self.T))
        self.store.update_job_state(job_id="j", build_hosts=[{"build_id": "B", "host": "h", "state": None}, *rows])

    def test_a_row_gone_since_the_start(self) -> None:
        # The log says that the build came there before the start, and when it was lost.
        came = [("build_usable", {"builds": {"h": ["B"]}}), ("build_shared", {"shard": "B", "host": "h"}),
                ("end", {"shard": "B", "worker": "h", "state": "done"}),
                ("end", {"shard": instance_id("B", "h"), "worker": "h", "state": "done"})]
        self._job(B=("done", self.T))
        for ev, fields in came:
            with self.subTest(ev=ev):
                self.log.event(ev, self.T, job="j", **fields)
                self._pass(self.T)  # a pass before the start's
                self._start("T", self.T + 1)
                self.log.event("build_outputs_lost", self.T + 2, job="j", host="h", builds=["B"])
                self._pass(self.T + 3)
                self.assertEqual(self._found(), [])
        self._start("T", self.T + 4)  # lost by then
        self._pass(self.T + 5)
        self.assertEqual(self._found(), [("T", {"B": "not asked for there"})])

    def test_a_row_gone_since_the_start_after_a_restart(self) -> None:
        # The monitor restarts after the build came, and the machine's rows go before it judges the start.
        for rotated in (False, True):
            with self.subTest(rotated=rotated):
                self._reset([])
                self.log.event("end", self.T, job="j", shard="B", worker="h", state="done")
                self._pass(self.T)
                if rotated:
                    os.replace(self.log.path, self.log.path.with_name(self.log.path.name + ".1"))
                    self.log.event("tick", self.T)
                    self._pass(self.T)  # the mark is in the new file, the build in the previous one
                self.monitor = TeamMonitor(self.store, self.store.config, mem_alert_gib=0.0)
                self._start("T", self.T + 1)
                self.log.event("build_outputs_lost", self.T + 2, job="j", host="h", builds=["B"])
                self._pass(self.T + 3)
                self.assertEqual(self._found(), [])
        self.monitor = TeamMonitor(self.store, self.store.config, mem_alert_gib=0.0)
        self._start("T", self.T + 4)  # lost before the restart: still found
        self._pass(self.T + 5)
        self.assertEqual(self._found(), [("T", {"B": "not asked for there"})])

    def test_an_always_shard_after_a_failed_build(self) -> None:
        self._job(_spec("B", kind="build"), {**_spec("T", after=["B"]), "always": True}, B=("failed", self.T + 1))
        self._start("T", self.T + 1)
        self._pass(self.T + 2)
        self.assertEqual(self._found(), [])
        self._start("T", self.T)  # the build had not failed yet: its outcome was open
        self._pass(self.T + 3)
        self.assertEqual(self._found(), [("T", {"B": "not asked for there"})])

    def test_a_fetch_needs_no_build(self) -> None:
        # Its row on the host went after its start, so its spec reads as that of build C, after B.
        self._job(_spec("B", kind="build"), _spec("C", kind="build", after=["B"]), B=("done", self.T), C=("done", self.T))
        fetch = instance_id("C", "h")
        self.store.update_job_state(job_id="j", instances=[{"shard_id": fetch, "instance_of": "C"}])
        self._start(fetch, self.T + 1, tokens=["dasteam-archive", "fetch"])
        self._pass(self.T + 2)
        self.assertEqual(self._found(), [])
        self._start(fetch, self.T + 3, tokens=["make"])
        self._pass(self.T + 4)
        self.assertEqual(self._found(), [(fetch, {"B": "not asked for there"})])

    def test_a_start_is_judged_once(self) -> None:
        self._job(B=("done", self.T))
        self._start("T", self.T + 1)
        self._pass(self.T + 2)
        self.monitor = TeamMonitor(self.store, self.store.config, mem_alert_gib=0.0)  # a restart
        with self.log.path.open("a") as f:
            f.write('{"t":1800000003.0,"ev":"start","job":"j",')  # a line not whole yet
        self._pass(self.T + 3)
        self.assertEqual(len(self._found()), 1)
        with self.log.path.open("a") as f:
            f.write('"shard":"T","attempt":2,"worker":"h"}\n')
        self._pass(self.T + 4)
        self.assertEqual(len(self._found()), 2)

    def test_the_log_rotates(self) -> None:
        self._job(B=("done", self.T))
        self._start("T", self.T + 1)
        os.replace(self.log.path, self.log.path.with_name(self.log.path.name + ".1"))
        self._pass(self.T + 1)  # no log at the moment: nothing is lost
        self._start("T", self.T + 2, attempt=2)
        self.assertEqual(self._pass(self.T + 3), "")
        self.assertEqual(len(self._found()), 2)
        for t in (4, 5):  # twice between two passes
            os.replace(self.log.path, self.log.path.with_name(self.log.path.name + ".1"))
            self._start("T", self.T + t, attempt=t)
        self.assertIn("rotated more than once", self._pass(self.T + 6))
        self.assertEqual(len(self._found()), 4)

    def test_one_alert_a_day_with_the_count_and_the_first_starts(self) -> None:
        self._job(B=("done", self.T))
        for i in range(12):
            self._start("T", self.T + i, attempt=i)
        self._pass(self.T + 20)
        self.assertEqual(_alerts(self.store), [])  # the burst may go on
        now = self.T + start_check.SETTLE_S
        self._pass(now)
        self._start("T", now + 1, attempt=99)
        self._pass(now + 2 * start_check.SETTLE_S)
        [alert] = _alerts(self.store)
        self.assertEqual((alert["topic"], alert["resolved_at"]), ("ops", None))
        self.assertIn("12 shard starts", alert["detail"])
        [mail] = _mail(self.store)
        body = self.store.read_messages([mail["id"]])[0]["body"]
        self.assertEqual((mail["to"], body.count("\n- j/T "), "\n- and 2 more\n" in body), (["Operator"], start_check.ROWS, True))

        self._pass(now + start_check.ALERT_EVERY_S)
        self.assertEqual([a["detail"].split(" on ")[0] for a in _alerts(self.store) if a["id"] != alert["id"]],
                         ["queue default: 1 shard start"])

    def test_what_cannot_be_read_stops_nothing(self) -> None:
        self._job(B=("done", self.T))
        self._start("T", self.T + 1)
        with mock.patch.object(self.store, "get_job", side_effect=OSError("store gone")):
            self.assertIn("info: the starts of queue default cannot be checked now: OSError: store gone", self._pass(self.T + 2))
            self.assertEqual(self._pass(self.T + 3), "")  # told once
        with mock.patch.object(Path, "open", side_effect=PermissionError("log")):
            self.assertIn("PermissionError: log", self._pass(self.T + 4))
        with mock.patch.object(start_check.StartCheck, "poll", side_effect=OSError("log")), redirect_stderr(io.StringIO()):
            self.monitor.check_once()  # the whole pass goes on
        self.assertEqual(self._found(), [])
        self.log.event("start", self.T + 5, job="j", worker="h")  # without a shard
        with self.log.path.open("a") as f:
            f.write('{"t":1,"ev":"start",}\n' + json.dumps({"t": 1}) + "\n")
        self.log.event("build_usable", self.T + 5, job="j", builds=None)
        said = self._pass(self.T + 6)  # the start of before is found all the same
        self.assertIn("is not JSON", said)
        self.assertIn("a `start` event of job j cannot be read", said)
        self.assertIn("a `build_usable` event of job j cannot be read", said)
        self.assertEqual([s for s, _ in self._found()], ["T"])


if __name__ == "__main__":
    unittest.main()
