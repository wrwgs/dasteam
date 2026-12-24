# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A manager declares its free slots like a member (architects, which run no sub-agents, do not):
`msg wait` and `msg check --status` ask for `--free`, its sub-agents move its slots, its spare
capacity alert goes to that manager (never to an architect: it is routine), and the managers' Stop
hook leaves a manager's slots to that alert."""

from __future__ import annotations

import io
import os
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import EX_USAGE, declares_capacity

os.environ["DASTEAM_CGROUP"] = "off"


class TestManagerCapacity(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], role="manager", status="managing")
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], role="developer", status="coding")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def sql(self, statement: str, *params: object) -> None:
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute(statement, params)
        conn.commit()
        conn.close()

    def msg(self, *argv: str, session: str = "p-sid") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": session}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def free(self, agent: str) -> dict[int, int]:
        row = next(r for r in self.store.who(topic="team-t", include_all=True) if r["agent"] == agent)
        return row["free_levels"]

    def join(self, name: str, model: str = "claude-opus-5-5") -> None:
        self.store.join_session(session_id=f"s-{name}", agent=name, topics=[], status="working", model=model)

    def architect(self) -> None:
        self.store.join_session(session_id="a-sid", agent="Ada", topics=["team-t"], role="architect", status="ruling")

    def monitor(self, **kw: float) -> TeamMonitor:
        self.cfg.monitor["disk_alert_gib"] = 0
        return TeamMonitor(self.store, self.cfg, manager="Priam", topic="team-t", mem_alert_gib=0.0,
                           listener_grace_s=1e9, **kw)

    def capacity_alerts(self) -> list[dict]:
        return [a for a in self.store.list_alerts() if a["kind"] == "member_capacity"]

    def alert_mail(self) -> list[list[str]]:
        return [m["to"] for m in self.store.recent_messages(topics=["team-t"]) if m["kind"] == "alert"]

    def architect_mail(self) -> list[dict]:
        return [m for m in self.store.recent_messages(topics=["team-t"])
                if m["sender_disp"] == "dasteam.monitor" and "Ada" in m["to"]]

    def test_who_declares_capacity(self) -> None:
        self.architect()
        roles = {r["agent"]: declares_capacity(r) for r in self.store.who(topic="team-t")}
        self.assertEqual(roles, {"Priam": True, "Hector": True, "Ada": False})
        self.join("Priam.scout")
        self.assertFalse(declares_capacity(self.store.get_session(session_id="s-Priam.scout")))

    def test_a_managers_subagents_move_its_slots_but_an_architects_do_not(self) -> None:
        self.architect()
        self.store.declare_free(agent="Priam", free={6: 3}, session_id="p-sid")
        self.store.declare_free(agent="Ada", free={6: 3}, session_id="a-sid")
        self.join("Priam.a")
        self.join("Priam.b")
        self.join("Ada.a")
        self.assertEqual((self.free("Priam"), self.free("Ada")), ({6: 1}, {6: 3}))
        self.store.leave_session(session_id="s-Priam.a")  # back, up to the declared limit
        self.assertEqual(self.free("Priam"), {6: 2})
        self.store.leave_session(session_id="s-Priam.b")
        self.store.leave_session(session_id="s-Priam.b")  # a second end returns nothing more
        self.assertEqual(self.free("Priam"), {6: 3})
        self.store.leave_session(session_id="s-Ada.a")
        self.assertEqual(self.free("Ada"), {6: 3})
        # A declaration resets the count and the limit, as a member's does.
        self.join("Priam.c")
        self.assertEqual(self.msg("status", "--free", "L6=1", "one slot")[0], 0)
        self.assertEqual(self.free("Priam"), {6: 1})
        self.store.leave_session(session_id="s-Priam.c")
        self.assertEqual(self.free("Priam"), {6: 2})

    def test_a_managers_slots_alert_itself_not_its_architect(self) -> None:
        self.architect()
        self.msg("status", "--free", "L6=1", "a slot")
        self.monitor().check_once()
        [alert] = self.capacity_alerts()
        self.assertEqual((alert["agent"], alert["dedup_key"], alert["owner"]),
                         ("priam", "member_capacity:priam:L6=1", "Priam"))
        self.assertEqual(self.alert_mail(), [["Priam"]])
        self.assertEqual(self.architect_mail(), [])
        self.assertIn("Priam has free slots L6=1", self.store.recent_messages(topics=["team-t"])[-1]["body"])
        # An architect may still answer as for a member: a stand-by resolves it and tells the manager.
        rc, _, err = self.msg("standby", "Priam", session="a-sid")
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.capacity_alerts(), [])
        [row] = [r for r in self.store.who(topic="team-t") if r["agent"] == "Priam"]
        self.assertEqual((row["standby"], row["standby_by"]), (True, "Ada"))
        self.assertIn("[free L6=1, standby] a slot", self.msg("who")[1])

    def test_a_managers_slots_go_to_itself_and_escalate_to_the_teams_managers(self) -> None:
        self.architect()
        self.store.join_session(session_id="q-sid", agent="Quinn", topics=["team-t"], role="manager", status="managing")
        self.msg("status", "--free", "L6=1", "a slot")
        mon = self.monitor()
        mon.escalate_s = 60.0
        mon.check_once()
        self.assertEqual(self.alert_mail(), [["Priam"]])
        # Escalated, it reaches the team's managers, the one whose slots they are included.
        later = float(self.capacity_alerts()[0]["created_at"]) + 3600
        mon._escalate(later)
        self.assertEqual([sorted(to) for to in self.alert_mail()], [["Priam"], ["Priam", "Quinn"]])
        self.assertEqual(self.architect_mail(), [])
        # A lone manager is told itself.
        self.store.leave_session(session_id="q-sid")
        self.sql("DELETE FROM alerts")
        self.sql("DELETE FROM messages")
        with redirect_stderr(io.StringIO()) as err:
            self.monitor().check_once()
        self.assertEqual(err.getvalue(), "")
        self.assertEqual(self.alert_mail(), [["Priam"]])
        self.assertEqual(self.architect_mail(), [])

    def test_an_architect_raises_no_capacity_alert_and_a_member_still_does(self) -> None:
        self.architect()
        self.store.declare_free(agent="Ada", free={6: 1}, session_id="a-sid")
        self.msg("status", "--free", "L6=2", "two slots", session="h-sid")
        self.monitor().check_once()
        self.assertEqual([a["agent"] for a in self.capacity_alerts()], ["hector"])
        self.assertEqual(self.alert_mail(), [["Priam"]])
        self.assertEqual(self.architect_mail(), [])

    def test_the_stop_hook_asks_a_manager_to_declare_but_leaves_its_slots_to_its_alert(self) -> None:
        self.architect()
        self.store.register_listener(listener_id="lp", agent="Priam", topics=["team-t"], session_id="p-sid",
                                     pid=os.getpid(), mode="manager")
        self.store.register_listener(listener_id="la", agent="Ada", topics=["team-t"], session_id="a-sid", pid=os.getpid())
        # A manager that never declared is asked once per stop; an architect is not.
        reason = evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg)["reason"]
        self.assertIn("declare your free slots with your status: add `--free L6=1`", reason)
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "p-sid", "stop_hook_active": True}, self.cfg))
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "a-sid"}, self.cfg))
        self.msg("status", "--free", "L6=1", "a slot")
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg))
        # Its own open capacity alert is not named to it; another member's still is.
        self.monitor().check_once()
        self.assertEqual([a["agent"] for a in self.capacity_alerts()], ["priam"])
        self.store.check_inbox(agent="Priam", topics=["team-t"], mode="manager")
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg))
        self.msg("status", "--free", "L6=2", "two slots", session="h-sid")
        self.monitor().check_once()
        self.store.check_inbox(agent="Priam", topics=["team-t"], mode="manager")
        reason = evaluate_stop_hook("claude", {"session_id": "p-sid"}, self.cfg)["reason"]
        self.assertIn("free slots waiting for your answer: Hector (L6=2) —", reason)
        self.assertNotIn("Priam (", reason)

    def test_the_refusals_show_the_flag_a_manager_lacks(self) -> None:
        rc, _, err = self.msg("--topic", "team-t", "wait", "--manager", "--status", "waiting on X", "--timeout", "0.05")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("msg wait needs --free L6=1", err)
        self.assertIn("msg wait --status \"waiting on review of #12\" --free 0", err)
        rc, _, err = self.msg("--topic", "team-t", "check", "--manager", "--status", "reading")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("add --free L6=1", err)
        self.assertEqual(self.msg("--topic", "team-t", "check", "--manager", "--status", "reading", "--free", "L6=1")[0], 0)
        self.assertEqual(self.free("Priam"), {6: 1})


if __name__ == "__main__":
    unittest.main()
