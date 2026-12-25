# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Who receives what, as things are when it is sent: members who are there, stand-ins for those
who are not, finished sessions cleaned up however they end, and the monitor's alert routing."""

from __future__ import annotations

import contextlib
import io
import sqlite3
import tempfile
import unittest
from pathlib import Path

from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.store.db import LocalStore
from dasteam.util import UsageError, now_ts


class TestRouting(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        for t in ("t1", "t2"):
            self.store.create_topic(t)
        self.store.join_session(session_id="p", agent="Priam", topics=["t1"], role="manager", status="managing")
        self.store.join_session(session_id="a", agent="Athens", topics=["t2"], role="manager", status="managing")
        self.store.join_session(session_id="h", agent="Hector", topics=["t1", "t2"], status="coding")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def age(self, session_id: str, seconds: float) -> None:
        """Make a session look quiet for `seconds` (no listener, no activity)."""
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("UPDATE sessions SET heartbeat_at = ? WHERE session_id = ?", (now_ts() - seconds, session_id))
        conn.commit()
        conn.close()

    def route(self, *agents: str, managers: bool = False) -> tuple[list[str], bool]:
        r = self.store.route_recipients(topic="t1", agents=list(agents), managers=managers)
        return r["to"], r["live"]

    def test_recipients_by_who_is_there(self) -> None:
        self.assertEqual(self.route("Hector"), (["Hector"], True))
        self.assertEqual(self.route("Nobody"), (["Nobody"], False))  # never joined: the mail waits
        self.store.join_session(session_id="h.fix", agent="Hector.fix", topics=[], status="fixing")
        self.age("h.fix", 3 * self.cfg.who_stale_s)
        self.assertEqual(self.route("Hector.fix"), (["Hector.fix", "Hector"], True))  # silent active sub-agent: keeps mailbox + parent
        self.store.leave_session(session_id="h.fix")
        self.assertEqual(self.route("Hector.fix"), (["Hector"], True))  # a gone sub-agent: its parent
        self.age("h", 3 * self.cfg.who_stale_s)
        self.assertEqual(self.route("Hector"), (["Hector", "Priam"], True))  # quiet: still his, and the managers'
        self.store.leave_session(session_id="h")
        self.assertEqual(self.route("Hector"), (["Hector", "Priam"], True))  # left (a restart): the same
        self.store.join_session(session_id="h2", agent="Hector", topics=["t1"], status="back")
        self.store.leave_session(session_id="h2", done_status="finished")
        self.assertEqual(self.route("Hector"), (["Priam"], True))  # retired: the managers only
        self.age("p", 3 * self.cfg.who_stale_s)
        self.assertEqual(self.route(managers=True), (["Priam"], False))  # nobody is there

    def test_a_subagent_waiting_on_its_job_stays_in_who(self) -> None:
        from dasteam.queue.manifest import single_shard_manifest
        self.store.join_session(session_id="conv/census", agent="Hector.census", topics=[], status="census job")
        self.age("conv/census", 3 * self.cfg.who_stale_s)
        names = lambda: {r["agent"]: r["state"] for r in self.store.who(topic="t1")}  # noqa: E731
        self.assertNotIn("Hector.census", names())  # silent: hidden
        manifest = single_shard_manifest(cmd=["true"], cwd=self.home, no_writes=True)
        self.store.submit_job(job_id="j1", queue_name="q", who="Hector.census", team="t1", prio="medium",
                              label="census", manifest=manifest)
        self.assertEqual(names()["Hector.census"], "alive")  # blocked in `queue wait` on its own job
        self.store.update_job_state(job_id="j1", state="done")
        self.assertNotIn("Hector.census", names())

    def test_a_done_status_ends_the_session_like_retire(self) -> None:
        self.store.join_session(session_id="h.fix", agent="Hector.fix", topics=[], status="fixing")
        self.store.add_pr_watch(repo="o/r", number=1, agent="Hector", topic="t1")
        self.store.create_alert(kind="member_idle", detail="idle", agent="hector", dedup_key="idle:h")
        self.store.update_status(agent="Hector", status="[DONE] all landed", session_id="h")
        self.assertEqual(self.store.get_session(session_id="h")["state"], "done")
        self.assertIsNone(self.store.get_session(session_id="h.fix"))  # its sub-agents left with it
        self.assertEqual(self.store.list_pr_watches(), [])
        self.assertEqual(self.store.list_alerts(open_only=True), [])
        # Only the session itself revives it; anyone else is told to rejoin.
        with self.assertRaises(UsageError):
            self.store.update_status(agent="Hector", status="still here?")
        self.assertEqual(self.store.update_status(agent="Hector", status="back", session_id="h")["state"], "active")

    def test_leave_reports_whether_anything_ended(self) -> None:
        self.assertFalse(self.store.leave_session(agent="Nobody")["left"])
        self.assertFalse(self.store.leave_session(agent="Hector.gone")["left"])
        self.assertTrue(self.store.leave_session(agent="Hector")["left"])
        self.assertFalse(self.store.leave_session(agent="Hector")["left"])

    def test_monitor_routes_alerts_to_every_team_and_skips_finished_ones(self) -> None:
        mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=0.0, member_idle_s=0,
                          task_stuck_s=0, stall_s=0, subagent_idle_s=0)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            mon.check_once()
        mail = {(m["topic"], tuple(m["to"])) for t in ("t1", "t2") for m in self.store.recent_messages(topics=[t])
                if m["kind"] == "alert" and "Hector" in m["body"]}
        self.assertEqual(mail, {("t1", ("Priam",)), ("t2", ("Athens",))})  # a member of two teams: both

        # A finished team's leftover task alerts nobody.
        self.store.create_topic("old")
        self.store.add_task(topic="old", title="leftover", owner="Ghost", assigner="Gone", ack_minutes=0.0)
        with contextlib.redirect_stderr(err):
            mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "ack_overdue"], [])

        # An alert nobody who is there receives says so.
        for sid in ("p", "a", "h"):
            self.age(sid, 3 * self.cfg.who_stale_s)
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            mon._emit_alert(kind="dispatcher_dead", dedup_key="dd", detail="queue q has no dispatcher")
        self.assertIn("reached nobody who is there", err.getvalue())


class TestConfigAndQueueTeam(unittest.TestCase):
    def test_local_servers_are_top_level_and_status_reaches_every_queue(self) -> None:
        from dasteam.cli import run_cli
        with tempfile.TemporaryDirectory() as d:
            Path(d, "config.toml").write_text(
                '[local]\nservers = ["lsp"]\ncap_gib = 2\nidle_minutes = 5\n[queues.a]\n[queues.b]\n', encoding="utf-8")
            cfg = load_config(home=Path(d), allow_unsafe_fs=True)
            self.assertEqual((cfg.local.servers, cfg.local.cap_gib, cfg.local.idle_s), (["lsp"], 2.0, 300.0))
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                run_cli(["--home", d, "status", "dispatcher"])
            self.assertEqual(out.getvalue().splitlines(), ["dispatcher a: not running", "dispatcher b: not running"])

    def test_a_jobs_team_is_the_submitters(self) -> None:
        import argparse
        from dasteam.queue.cli import _notify_target, _team
        with tempfile.TemporaryDirectory() as d:
            cfg = load_config(home=Path(d), allow_unsafe_fs=True)
            store = LocalStore(cfg)
            try:
                for t in ("t1", "t2"):
                    store.create_topic(t)
                store.join_session(session_id="h", agent="Hector", topics=["t1"])
                store.join_session(session_id="h.fix", agent="Hector.fix", topics=[], status="fixing")
                store.join_session(session_id="m", agent="Multi", topics=["t1", "t2"])
                args = argparse.Namespace(team=None, notify=None, notify_topic=None, wait=False, no_notify=False)
                self.assertEqual(_team(store, args, "Hector.fix"), "t1")  # a sub-agent: its parent's team
                self.assertEqual(_team(store, args, "Outsider"), "default")
                with self.assertRaises(UsageError):
                    _team(store, args, "Multi")
                self.assertEqual(_notify_target(store, args, "Multi", "t2"), ("Multi", "t2"))  # the job's team
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
