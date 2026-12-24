# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`msg wait --status` and `msg check --status`: one command sets the status, as `msg status`
does, and arms the listener or reads the mail (Codex, woken by `dasteam watch`, runs `msg check`)."""

from __future__ import annotations

import io
import os
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from typing import Any, Callable
from unittest import mock

from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.config import load_config
from dasteam.daemon.watch import run_codex_watcher
from dasteam.levels import load_free
from dasteam.msg.cli import run_cli
from dasteam.msg.service import wait_for_mail
from dasteam.store.db import LocalStore
from dasteam.util import EX_TEMPFAIL, EX_USAGE, host_name, now_ts

DEADLINE_S = 20.0  # an upper bound for a condition to appear, never a measured delay


def until(cond: Callable[[], Any], what: str) -> Any:
    end = time.monotonic() + DEADLINE_S
    while time.monotonic() < end:
        got = cond()
        if got:
            return got
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


class StatusCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.store.join_session(session_id="w-1", agent="Worker", topics=["t"], status="coding")
        self.store.join_session(session_id="m-1", agent="Lead", topics=["t"], role="manager", status="managing")
        self.store.join_session(session_id="a-1", agent="Ada", topics=["t"], role="architect", status="ruling")
        self.store.declare_free(agent="Worker", free=0, session_id="w-1")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def msg(self, *argv: str, agent: str = "Worker", session: str = "w-1") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            rc = run_cli(["--home", str(self.home), "--as", agent, "--session", session, "--topic", "t", *argv])
        return rc, out.getvalue(), err.getvalue()

    def session(self, sid: str = "w-1") -> dict[str, Any]:
        return self.store.get_session(session_id=sid)

    def age_status(self, sid: str = "w-1") -> None:
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET status_at = status_at - 1200, free_at = free_at - 1200 "
                         "WHERE session_id = ?", (sid,))

    def mail(self, to: str = "Worker") -> None:
        self.store.send_message(topic="t", sender="Lead", to=[to], kind="question", body="look at #12")


class TestWaitStatus(StatusCase):
    def test_the_status_and_capacity_are_set_and_the_wait_delivers(self) -> None:
        self.age_status()
        self.mail()
        rc, out, err = self.msg("wait", "--status", "waiting on review of #12", "--free", "L6=1", "--debounce", "0")
        self.assertEqual(rc, 0, err)
        self.assertIn("look at #12", out)
        self.assertNotIn("your status is", err)  # set before the stale-status warning is considered
        sess = self.session()
        self.assertEqual(sess["status"], "waiting on review of #12")
        self.assertLess(now_ts() - float(sess["status_at"]), 600)
        self.assertGreaterEqual(float(sess["free_at"]), float(sess["status_at"]))
        [row] = [r for r in self.store.who(topic="t") if r["agent"] == "Worker"]
        self.assertEqual(row["free"], 1)
        hist = self.store.status_history(agent="Worker", since_s=3600)
        self.assertEqual((hist[-1]["status"], hist[-1]["free"]), ("waiting on review of #12", "L6=1"))

    def test_the_stop_hook_sees_a_status_set_this_way(self) -> None:
        self.age_status()
        # No listener remains after the wait, so the Stop hook blocks: it must not also ask for
        # the status or the capacity, which the wait set.
        rc, _, _ = self.msg("wait", "--status", "waiting on Lead", "--free", "0", "--timeout", "0.05")
        self.assertEqual(rc, 2)
        reason = evaluate_stop_hook("claude", {"session_id": "w-1"}, self.cfg)["reason"]
        self.assertIn("no active listener", reason)
        self.assertNotIn("msg status", reason)
        self.assertNotIn("declare your free slots", reason)

    def test_the_status_is_set_before_a_queued_wait_takes_over(self) -> None:
        self.store.register_listener(listener_id="live", agent="Worker", topics=["t"], session_id="w-1",
                                     host=host_name(), pid=os.getpid())
        res: dict[str, Any] = {}
        th = threading.Thread(target=lambda: res.setdefault(
            "r", self.msg("wait", "--status", "waiting on CI", "--free", "0", "--debounce", "0")), daemon=True)
        th.start()
        until(lambda: self.store.query_sql("SELECT 1 FROM listener_waiters"), "the wait to queue")
        self.assertEqual(self.session()["status"], "waiting on CI")  # while it is still queued
        self.store.unregister_listener(listener_id="live")
        until(lambda: self.store.active_listeners(session_id="w-1"), "the takeover")
        self.mail()
        th.join(DEADLINE_S)
        rc, out, err = res["r"]
        self.assertEqual(rc, 0, err)
        self.assertIn("listener pid", err)
        self.assertIn("look at #12", out)

    def test_mail_committed_during_an_empty_probe_is_seen_on_the_next_poll(self) -> None:
        unread = self.store.unread
        probes = 0

        def empty_then_mail(**kw: Any) -> dict[str, Any]:
            nonlocal probes
            probes += 1
            result = unread(**kw)
            if probes == 1:
                self.assertEqual(result["actionable_count"], 0)
                # This commit is after the read. Recording a fresh WAL stamp here would hide it.
                self.mail()
            return result

        with mock.patch.object(self.store, "unread", side_effect=empty_then_mail):
            rc, res = wait_for_mail(
                self.store, self.cfg, agent="Worker", topics=["t"], session_id="w-1",
                timeout_s=DEADLINE_S, debounce_s=0.0, heartbeat_interval_s=60.0, poll_interval_s=0.25,
            )
        self.assertEqual(rc, 0)
        self.assertEqual([m["body"] for m in res["messages"]], ["look at #12"])
        self.assertEqual(probes, 2)

    def test_the_rules_of_wait_and_status_still_hold(self) -> None:
        # A member that takes assigned work still waits with --free; refused, nothing is set.
        rc, _, err = self.msg("wait", "--status", "waiting on X", "--timeout", "0.05")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg wait needs --free L6=1", err)
        self.assertEqual(self.session()["status"], "coding")
        # An empty status, and a finish, are refused before any wait.
        self.assertEqual(self.msg("wait", "--status", " ", "--free", "0", "--timeout", "0.05")[0], EX_USAGE)
        rc, _, err = self.msg("wait", "--status", "[DONE] all merged", "--free", "0", "--timeout", "0.05")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg retire", err)
        self.assertEqual(self.session()["state"], "active")
        # A manager declares its free slots as a member does; an architect (it runs no sub-agents) does not.
        rc, _, err = self.msg("wait", "--status", "waiting on Worker", "--timeout", "0.05", agent="Lead", session="m-1")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg wait needs --free L6=1", err)
        self.assertIn('msg wait --status "waiting on review of #12" --free 0', err)
        self.assertEqual(self.session("m-1")["status"], "managing")
        rc, _, err = self.msg("wait", "--manager", "--timeout", "0.05", "--free", "L6=1", agent="Lead", session="m-1")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn('msg wait needs --status "<what you are waiting on>"', err)
        self.assertEqual(self.msg("wait", "--manager", "--status", "waiting on Worker", "--free", "L6=1",
                                  "--timeout", "0.05", agent="Lead", session="m-1")[0], 2)
        self.assertEqual(self.session("m-1")["status"], "waiting on Worker")
        self.assertEqual(load_free(self.session("m-1")["free_levels"]), {6: 1})
        self.assertEqual(self.msg("wait", "--status", "ruling", "--timeout", "0.05", agent="Ada", session="a-1")[0], 2)
        self.assertEqual(self.session("a-1")["status"], "ruling")
        # A sub-agent's wait comes back in slices with its status set; its capacity is its parent's.
        self.store.join_session(session_id="ws-1", agent="Worker.scout", topics=["t"], status="scouting")
        rc, _, err = self.msg("wait", "--status", "waiting on Worker", "--slice", "0.05",
                              agent="Worker.scout", session="ws-1")
        self.assertEqual(rc, EX_TEMPFAIL, err)
        self.assertEqual(self.session("ws-1")["status"], "waiting on Worker")
        rc, _, err = self.msg("wait", "--status", "waiting", "--free", "L6=1", "--slice", "0.05",
                              agent="Worker.scout", session="ws-1")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("parent's to declare", err)
        # Without --status a member's wait is refused, and nothing about the status changes.
        before = self.session()["status_at"]
        rc, _, err = self.msg("wait", "--free", "0", "--timeout", "0.05")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn('msg wait needs --status "<what you are waiting on>"', err)
        self.assertEqual((self.session()["status"], self.session()["status_at"]), ("coding", before))


class TestWakeTexts(StatusCase):
    """What wakes or holds a root member names the command with the flags it needs."""

    def test_the_codex_wake_and_the_stop_hook_name_status_and_capacity(self) -> None:
        for agent, sid, flags in (("Worker", "w-1", ' --status "..." --free L6=1'), ("Lead", "m-1", ' --status "..." --free L6=1'),
                             ("Ada", "a-1", ' --status "..."')):
            self.mail(agent)
            out = io.StringIO()
            with redirect_stdout(out):
                run_codex_watcher(self.store, self.cfg, agent=agent, topics=["t"], session_id=sid, thread_id="x",
                                  once=True, dry_run=True, debounce_s=0)
            self.assertIn(f"Run `msg check{flags}` to report and read, then handle.", out.getvalue())
            self.store.check_inbox(agent=agent, topics=["t"], session_id=sid)
            reason = evaluate_stop_hook("claude", {"session_id": sid}, self.cfg)["reason"]
            self.assertIn(f"no active listener — arm background `msg wait{flags}`", reason)


class TestCheckStatus(StatusCase):
    """The same for `msg check`."""

    def test_the_status_and_capacity_are_set_and_the_check_reads(self) -> None:
        self.age_status()
        self.mail()
        rc, out, err = self.msg("check", "--status", "answering #12", "--free", "L6=1")
        self.assertEqual(rc, 0, err)
        self.assertIn("look at #12", out)
        self.assertNotIn("your status is", err)
        sess = self.session()
        self.assertEqual(sess["status"], "answering #12")
        self.assertGreaterEqual(float(sess["free_at"]), float(sess["status_at"]))
        reason = evaluate_stop_hook("codex", {"session_id": "w-1"}, self.cfg)["reason"]
        self.assertIn("no active watcher", reason)
        self.assertNotIn("msg status", reason)
        self.assertNotIn("declare your free slots", reason)

    def test_the_rules_of_check_and_status_hold(self) -> None:
        rc, _, err = self.msg("check", "--status", "reading")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("add --free L6=1", err)
        self.assertEqual(self.session()["status"], "coding")
        self.assertEqual(self.msg("check", "--status", "", "--free", "0")[0], EX_USAGE)
        rc, _, err = self.msg("check", "--status", "[DONE] merged", "--free", "0")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg retire", err)
        rc, _, err = self.msg("check", "--free", "0")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("--free goes with --status", err)
        rc, _, err = self.msg("check", "--status", "reading mail", agent="Lead", session="m-1")
        self.assertEqual(rc, EX_USAGE)  # a manager declares its free slots too
        self.assertIn("add --free L6=1", err)
        self.assertEqual(self.msg("check", "--status", "reading mail", "--free", "0", agent="Lead", session="m-1")[0], 0)
        self.assertEqual(self.session("m-1")["status"], "reading mail")
        self.assertEqual(self.msg("check", "--status", "reading mail", agent="Ada", session="a-1")[0], 0)  # an architect does not
        # Without --status, check changes no status.
        before = self.session()["status_at"]
        self.assertEqual(self.msg("check")[0], 0)
        self.assertEqual(self.session()["status_at"], before)


if __name__ == "__main__":
    unittest.main()
