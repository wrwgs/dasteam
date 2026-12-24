# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A member's second `msg wait` queues behind the live listener and takes over when it ends
(never refused while the live one may be about to return); one waiter may queue, a third is refused."""

from __future__ import annotations

import io
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.msg.cli import run_cli
from dasteam.msg.service import wait_for_mail
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.util import EX_TEMPFAIL, host_name

DEADLINE_S = 20.0  # an upper bound for a condition to appear, never a measured delay


def until(cond: Callable[[], Any], what: str) -> Any:
    end = time.monotonic() + DEADLINE_S
    while time.monotonic() < end:
        got = cond()
        if got:
            return got
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


class ListenerCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="s-1", agent="Worker", topics=["t"])
        self.threads: list[threading.Thread] = []

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def stand_in(self, listener_id: str = "first", *, pid: int | None = None) -> None:
        """A live listener of Worker's session (this process stands in for it)."""
        self.store.register_listener(listener_id=listener_id, agent="Worker", topics=["t"], session_id="s-1",
                                     host=host_name(), pid=pid or os.getpid())

    def waiters(self) -> list[str]:
        return [r["waiter_id"] for r in self.store.query_sql("SELECT waiter_id FROM listener_waiters")]

    def listeners(self) -> list[str]:
        return [l["listener_id"] for l in self.store.active_listeners(session_id="s-1")]

    def start_wait(self, name: str, out: dict[str, Any], *, store: Any = None, **kw: Any) -> threading.Thread:
        def run() -> None:
            out[name] = wait_for_mail(
                store or self.store, self.cfg, agent="Worker", topics=["t"], session_id="s-1", debounce_s=0.0,
                heartbeat_interval_s=0.2, poll_interval_s=0.02,
                on_queued=lambda live: out.setdefault(f"{name}-queued", live), **kw)

        th = threading.Thread(target=run, daemon=True)
        th.start()
        self.threads.append(th)
        return th

    def mail(self, body: str) -> None:
        self.store.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body=body)


class TestQueuedWait(ListenerCase):
    def test_second_wait_takes_over_and_receives_the_next_mail(self) -> None:
        out: dict[str, Any] = {}
        a = self.start_wait("a", out)
        first = until(lambda: self.listeners(), "the first wait to listen")
        b = self.start_wait("b", out)
        # Its place is visible (the waiter row) before its thread is told: wait for the telling.
        until(lambda: "b-queued" in out, "the second wait to be told it queued")
        self.assertEqual(len(self.waiters()), 1)  # told once, with the live listener
        self.assertEqual(out["b-queued"]["listener_id"], first[0])
        self.assertTrue(b.is_alive())
        self.assertEqual(self.listeners(), first)  # the queued wait is not a listener

        # A third is refused, at once, with the live listener named.
        rc, res = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["t"], session_id="s-1", timeout_s=30.0,
                                poll_interval_s=0.02)
        self.assertEqual((rc, res["queue_full"], res["listener"]["listener_id"]), (4, True, first[0]))

        # The live listener returns with mail; the queued wait becomes the listener without taking it.
        self.mail("one")
        a.join(DEADLINE_S)
        rc_a, batch_a = out["a"]
        self.assertEqual((rc_a, [m["body"] for m in batch_a["messages"]]), (0, ["one"]))
        until(lambda: self.listeners() and self.listeners() != first, "the queued wait to take over")
        self.assertTrue(b.is_alive())
        self.assertEqual(self.waiters(), [])
        self.mail("two")
        b.join(DEADLINE_S)
        rc_b, batch_b = out["b"]
        self.assertEqual((rc_b, [m["body"] for m in batch_b["messages"]]), (0, ["two"]))
        self.assertEqual(self.listeners(), [])

    def test_it_takes_over_when_the_live_listener_row_is_released(self) -> None:
        self.stand_in()
        out: dict[str, Any] = {}
        b = self.start_wait("b", out)
        until(lambda: self.waiters(), "the wait to queue")
        self.assertEqual(self.listeners(), ["first"])
        self.store.unregister_listener(listener_id="first")
        until(lambda: self.listeners(), "the takeover")
        self.assertNotEqual(self.listeners(), ["first"])
        self.mail("x")
        b.join(DEADLINE_S)
        self.assertEqual(out["b"][0], 0)

    def test_it_takes_over_when_the_pid_of_the_live_listener_is_dead(self) -> None:
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        self.stand_in(pid=dead.pid)  # on this host: its pid is checked, so it never counts as live
        self.assertEqual(self.listeners(), [])
        res = self.store.claim_listener(listener_id="w", agent="Worker", topics=["t"], session_id="s-1")
        self.assertEqual(res["status"], "claimed")

    def test_it_takes_over_when_the_heartbeat_of_the_live_listener_is_stale(self) -> None:
        self.stand_in()
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE listeners SET heartbeat_at = heartbeat_at - ?", (self.cfg.listener_stale_s + 5,))
        self.assertEqual(self.store.claim_listener(listener_id="w", agent="Worker", topics=["t"],
                                                   session_id="s-1")["status"], "claimed")

    def test_a_dead_waiter_does_not_hold_the_queue(self) -> None:
        dead = subprocess.Popen([sys.executable, "-c", "pass"])
        dead.wait()
        self.stand_in()

        def claim(name: str, pid: int) -> str:
            return self.store.claim_listener(listener_id=name, agent="Worker", topics=["t"], session_id="s-1",
                                             pid=pid)["status"]

        self.assertEqual(claim("gone", dead.pid), "queued")
        self.assertEqual(claim("w", os.getpid()), "queued")
        self.assertEqual(self.waiters(), ["w"])

    def test_the_timeout_counts_the_time_queued(self) -> None:
        self.stand_in()
        started = time.monotonic()
        queued: list[Any] = []
        rc, _ = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["t"], session_id="s-1", timeout_s=0.4,
                              poll_interval_s=0.02, on_queued=queued.append)
        self.assertEqual(rc, 2)
        self.assertGreaterEqual(time.monotonic() - started, 0.4)
        self.assertEqual(len(queued), 1)
        self.assertEqual((self.waiters(), self.listeners()), ([], ["first"]))  # it leaves the queue

    def test_a_slice_ends_a_queued_wait_with_run_again(self) -> None:
        self.stand_in()
        err = io.StringIO()
        with redirect_stderr(err):
            rc = run_cli(["--home", str(self.home), "--as", "Worker", "--session", "s-1", "--topic", "t",
                          "wait", "--slice", "0.3", "--status", "waiting on CI", "--free", "0"])
        self.assertEqual(rc, EX_TEMPFAIL)
        lines = err.getvalue().splitlines()
        self.assertEqual(lines[0], f"msg wait: listener pid {os.getpid()} is live; this one takes over when it ends")
        self.assertIn("no mail yet", lines[1])
        self.assertEqual(len(lines), 2)
        self.assertEqual(self.waiters(), [])

    def test_a_queued_wait_ends_with_its_session(self) -> None:
        self.store.join_session(session_id="sub-1", agent="Worker.sub", topics=["t"])
        out: dict[str, Any] = {}

        def run() -> None:
            out["rc"], _ = wait_for_mail(self.store, self.cfg, agent="Worker.sub", topics=["t"], session_id="sub-1",
                                         heartbeat_interval_s=0.1, poll_interval_s=0.02, timeout_s=30.0)

        # No listener of its own agent is live, so it would claim at once: stand one in for it.
        self.store.register_listener(listener_id="sub-first", agent="Worker.sub", topics=["t"], session_id="sub-1",
                                     host=host_name(), pid=os.getpid())
        th = threading.Thread(target=run, daemon=True)
        th.start()
        until(lambda: self.store.query_sql("SELECT 1 FROM listener_waiters WHERE agent = 'worker.sub'"), "queueing")
        self.store.leave_session(session_id="sub-1", agent="Worker.sub")
        th.join(DEADLINE_S)
        self.assertEqual(out.get("rc"), 3)  # it does not take over for a removed session
        self.assertEqual(self.store.active_listeners(agent="Worker.sub"), [])

    def test_a_queued_wait_ends_with_its_session_however_late_it_runs_on(self) -> None:
        # Once its place in the queue is visible, the session may be removed before the waiting
        # thread runs again (a loaded host): the wait still ends as a removed session's wait.
        self.store.join_session(session_id="sub-1", agent="Worker.sub", topics=["t"])
        self.store.register_listener(listener_id="sub-first", agent="Worker.sub", topics=["t"], session_id="sub-1",
                                     host=host_name(), pid=os.getpid())
        left = threading.Event()
        get_session = self.store.get_session

        def late_after_queueing(**kw: Any) -> Any:
            if threading.current_thread() is th and self.waiters():
                left.wait(DEADLINE_S)  # descheduled right after queueing, until the session is gone
            return get_session(**kw)

        out: dict[str, Any] = {}

        def run() -> None:
            out["rc"], _ = wait_for_mail(self.store, self.cfg, agent="Worker.sub", topics=["t"], session_id="sub-1",
                                         heartbeat_interval_s=0.1, poll_interval_s=0.02, timeout_s=DEADLINE_S)

        th = threading.Thread(target=run, daemon=True)
        with mock.patch.object(self.store, "get_session", side_effect=late_after_queueing):
            th.start()
            until(lambda: self.waiters(), "queueing")
            self.store.leave_session(session_id="sub-1", agent="Worker.sub")
            left.set()
            th.join(DEADLINE_S + 5)
        self.assertEqual(out.get("rc"), 3)

    def test_an_orphaned_queued_wait_ends_without_taking_over(self) -> None:
        self.stand_in()
        with mock.patch("dasteam.msg.service.os.getppid", side_effect=[12345] + [1] * 1000):
            rc, res = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["t"], session_id="s-1",
                                    timeout_s=30.0, poll_interval_s=0.02)
        self.assertEqual((rc, res.get("orphaned")), (3, True))
        self.assertEqual((self.waiters(), self.listeners()), ([], ["first"]))

    def test_a_queued_wait_is_not_counted_as_listening(self) -> None:
        def listening() -> list[bool]:
            return [r["listening"] for r in self.store.who(topic="t") if r["agent"] == "Worker"]

        self.assertEqual(listening(), [False])
        with self.store._tx(write=True) as conn:  # a waiter row alone: nobody listens
            conn.execute(
                "INSERT INTO listener_waiters(waiter_id, session_id, agent, host, pid, queued_at, heartbeat_at) "
                "VALUES ('w', 's-1', 'worker', ?, ?, 0, 0)", (host_name(), os.getpid()))
        self.assertEqual(listening(), [False])
        self.stand_in()
        self.assertEqual(listening(), [True])


class TestQueuedWaitRemote(ListenerCase):
    def test_a_wait_through_the_daemon_queues_and_takes_over(self) -> None:
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th.start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            local = self.store
            local.register_listener(listener_id="first", agent="Worker", topics=["t"], session_id="s-1",
                                    host=host_name(), pid=os.getpid())
            out: dict[str, Any] = {}
            b = self.start_wait("b", out, store=remote, timeout_s=DEADLINE_S)
            until(lambda: local.query_sql("SELECT 1 FROM listener_waiters"), "the wait to queue")
            local.unregister_listener(listener_id="first")
            until(lambda: local.active_listeners(session_id="s-1"), "the takeover")
            local.send_message(topic="t", sender="Lead", to=["Worker"], kind="note", body="x")
            b.join(DEADLINE_S)
            self.assertEqual(out["b"][0], 0)
            self.assertEqual(local.query_sql("SELECT 1 FROM listener_waiters"), [])
        finally:
            srv.shutdown()
            srv.server_close()


class TestClaimRace(ListenerCase):
    ROUNDS = 25

    def race(self, ids: list[str]) -> list[str]:
        barrier = threading.Barrier(len(ids))
        got: dict[str, str] = {}

        def claim(i: str) -> None:
            barrier.wait()
            got[i] = self.store.claim_listener(listener_id=i, agent="Worker", topics=["t"], session_id="s-1",
                                               pid=os.getpid())["status"]

        ths = [threading.Thread(target=claim, args=(i,)) for i in ids]
        for th in ths:
            th.start()
        for th in ths:
            th.join(DEADLINE_S)
        return sorted(got.values())

    def test_two_claims_with_no_listener_leave_exactly_one_listener(self) -> None:
        for n in range(self.ROUNDS):
            self.assertEqual(self.race([f"a{n}", f"b{n}"]), ["claimed", "queued"], n)
            self.assertEqual(len(self.listeners()), 1, n)
            self.assertEqual(len(self.waiters()), 1, n)
            with self.store._tx(write=True) as conn:
                conn.execute("DELETE FROM listeners")
                conn.execute("DELETE FROM listener_waiters")

    def test_two_claims_behind_a_live_listener_queue_exactly_one(self) -> None:
        self.stand_in()
        for n in range(self.ROUNDS):
            self.assertEqual(self.race([f"a{n}", f"b{n}"]), ["full", "queued"], n)
            self.assertEqual(self.listeners(), ["first"], n)
            with self.store._tx(write=True) as conn:
                conn.execute("DELETE FROM listener_waiters")

    def test_the_queued_wait_and_a_new_wait_race_for_the_freed_place(self) -> None:
        for n in range(self.ROUNDS):
            self.stand_in()
            self.assertEqual(self.store.claim_listener(listener_id=f"q{n}", agent="Worker", topics=["t"],
                                                       session_id="s-1", pid=os.getpid())["status"], "queued")
            self.store.unregister_listener(listener_id="first")
            self.assertEqual(self.race([f"q{n}", f"new{n}"]), ["claimed", "queued"], n)
            self.assertEqual(len(self.listeners()), 1, n)
            with self.store._tx(write=True) as conn:
                conn.execute("DELETE FROM listeners")
                conn.execute("DELETE FROM listener_waiters")


if __name__ == "__main__":
    unittest.main()
