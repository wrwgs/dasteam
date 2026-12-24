# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`listener_dead` of a manager reaches someone who can act: the owner and the team's other
managers, never an architect (it is routine); only when nobody else is there, the manager, who
reads it when it listens again."""

from __future__ import annotations

import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any

from dasteam.config import load_config
from dasteam.daemon.monitor import TeamMonitor
from dasteam.store.db import LocalStore


class TestManagerListenerAlert(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.cfg.monitor["disk_alert_gib"] = 0
        self.cfg.web = {}
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t")
        self.join("Boss", "manager")
        self.mon = TeamMonitor(self.store, self.cfg, mem_alert_gib=0.0, listener_grace_s=0.0)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def join(self, name: str, role: str = "member") -> None:
        self.store.join_session(session_id=name, agent=name, topics=["t"], role=role)

    def listen(self, *names: str) -> None:
        for name in names:
            self.store.register_listener(listener_id=f"l-{name}", agent=name, topics=["t"], session_id=name,
                                         pid=os.getpid())

    def alert_mail(self) -> list[tuple[str, list[str]]]:
        return sorted((m["kind"], m["to"]) for m in self.store.recent_messages(topics=["t"])
                      if m["sender_disp"] == "dasteam.monitor")

    def architect_mail(self) -> list[dict[str, Any]]:
        return [m for m in self.store.recent_messages(topics=["t"])
                if m["sender_disp"] == "dasteam.monitor" and "Arch" in m["to"]]

    def alerts(self) -> list[dict[str, Any]]:
        return [a for a in self.store.list_alerts(open_only=True) if a["kind"] == "listener_dead"]

    def test_it_goes_to_the_owner_as_a_block_never_to_the_architect(self) -> None:
        self.join("Arch", "architect")
        self.store.set_quiet(agent="Arch", topic="t", by="Boss")
        self.listen("Arch")
        self.cfg.web = {"as": "Owner"}
        self.mon.check_once()
        self.mon.check_once()  # one alert, one mail, per episode
        self.assertEqual([a["agent"] for a in self.alerts()], ["boss"])
        self.assertEqual(self.alert_mail(), [("block", ["Owner"])])
        self.assertEqual(self.architect_mail(), [])
        self.assertEqual(self.store.unread(agent="Arch", topics=["t"])["actionable_count"], 0)
        self.listen("Boss")
        self.mon.check_once()
        self.assertEqual(self.alerts(), [])

    def test_without_an_architect_it_goes_to_the_owner(self) -> None:
        self.cfg.web = {"as": "Owner"}
        self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("block", ["Owner"])])

    def test_the_teams_other_managers_still_get_it(self) -> None:
        self.join("Deputy", "manager")
        self.join("Arch", "architect")
        self.listen("Deputy", "Arch")
        self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("alert", ["Deputy"])])
        self.assertEqual(self.architect_mail(), [])
        self.cfg.web = {"as": "Owner"}
        with self.store._tx(write=True) as conn:
            conn.execute("DELETE FROM alerts")
        self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("alert", ["Deputy"]), ("alert", ["Deputy"]), ("block", ["Owner"])])
        self.assertEqual(self.architect_mail(), [])

    def test_with_nobody_above_it_is_mailed_to_the_manager_and_said(self) -> None:
        err = io.StringIO()
        with redirect_stderr(err):
            self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("alert", ["Boss"])])
        self.assertIn("the team has no other manager and [web] as names no owner", err.getvalue())

    def test_with_only_an_architect_besides_it_is_mailed_to_the_manager_not_the_architect(self) -> None:
        self.join("Arch", "architect")
        self.listen("Arch")
        err = io.StringIO()
        with redirect_stderr(err):
            self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("alert", ["Boss"])])
        self.assertEqual(self.architect_mail(), [])
        self.assertIn("the team has no other manager and [web] as names no owner", err.getvalue())

    def test_the_reminder_goes_the_same_way(self) -> None:
        self.join("Arch", "architect")
        self.listen("Arch")
        self.cfg.web = {"as": "Owner"}
        self.mon.check_once()
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE alerts SET created_at = created_at - 7200")
        self.mon.check_once()
        self.assertEqual(self.alert_mail(), [("block", ["Owner"]), ("block", ["Owner"])])
        self.assertEqual(self.architect_mail(), [])

    def test_a_developer_without_a_listener_is_reported_to_the_manager(self) -> None:
        self.join("Dev")
        self.join("Arch", "architect")
        self.listen("Boss", "Arch")
        self.cfg.web = {"as": "Owner"}
        self.mon.check_once()
        self.assertEqual([a["agent"] for a in self.alerts()], ["dev"])
        self.assertEqual(self.alert_mail(), [("alert", ["Boss"])])


if __name__ == "__main__":
    unittest.main()
