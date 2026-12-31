# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Which names a blank add may give (docs/managed.md, "A member named by the model"): none of a
member that exists, active or sleeping; a removed member's, of which the new one inherits nothing."""

from __future__ import annotations

import tempfile
import unittest
from types import SimpleNamespace
from typing import Any
from unittest import mock

from dasteam.config import load_config
from dasteam.managed.team import Managed, name_prompt
from dasteam.store.db import LocalStore
from dasteam.util import Conflict, UsageError


class Case(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = LocalStore(load_config(home=tmp.name))
        self.addCleanup(self.store.close)
        for i, t in enumerate(("alpha", "beta")):
            self.store.create_topic(t)
            self.store.create_managed_team(host=f"h{i}", topic=t, socket="s", bridge_token="t")
        self.member("Boss")
        self.join("Boss", role="manager")

    def member(self, name: str, topic: str = "alpha", **kw: Any) -> dict[str, Any]:
        return self.store.add_managed_member(topic=topic, name=name, cli="claude", role="developer", cwd="/", **kw)

    def join(self, name: str, sid: str = "", topic: str = "alpha", role: str = "developer") -> None:
        self.store.join_session(session_id=sid or f"s-{name.lower()}", agent=name, topics=[topic], cli="claude",
                                host="h", role=role)

    def retired(self, name: str = "Ares") -> None:
        self.join(name)
        self.store.leave_session(session_id=f"s-{name.lower()}", done_status="finished")

    def recycle(self, name: str = "Ares", topic: str = "alpha") -> dict[str, Any]:
        return self.member(name, topic, unused=True)

    def assert_exists(self, name: str = "Ares") -> None:
        self.assertIn(name, self.store.team_member_names())
        with self.assertRaisesRegex(Conflict, f"{name} is taken"):
            self.recycle(name.lower())


class TestExisting(Case):
    def test_active_and_left_members_exist_and_retired_ones_do_not(self) -> None:
        self.join("Ares")
        self.assert_exists()
        self.store.leave_session(session_id="s-ares")
        self.assert_exists()
        self.join("Ares")
        self.store.leave_session(session_id="s-ares", done_status="finished")
        self.assertEqual(self.store.team_member_names(topic="alpha"), ["Boss"])
        self.recycle()

    def test_a_session_left_before_the_retirement_does_not_count(self) -> None:
        self.join("Ares", "s-1")
        self.store.leave_session(session_id="s-1")
        self.join("Ares", "s-2")
        self.store.leave_session(session_id="s-2", done_status="finished")
        self.assertEqual(self.store.team_member_names(), ["Boss"])
        self.join("Ares", "s-3")
        self.store.leave_session(session_id="s-3")  # back, and asleep
        self.assert_exists()

    def test_a_registered_member_exists_whatever_its_session(self) -> None:
        self.retired()
        self.member("Ares", "beta")
        self.assert_exists()
        self.assertEqual(self.store.team_member_names(topic="alpha"), ["Boss"])
        self.assertEqual(self.store.team_member_names(topic="beta"), ["Ares"])
        self.assertEqual(self.store.team_member_names(), ["Boss", "Ares"])

    def test_removal_ends_the_member_asleep_or_forced(self) -> None:
        for left in (True, False):
            with self.subTest(left=left):
                self.member("Ares")
                self.join("Ares")
                if left:
                    self.store.leave_session(session_id="s-ares")
                self.store.remove_managed_member(topic="alpha", name="Ares", retire=True)
                self.assertEqual(self.store.get_session("s-ares")["state"], "done")
                self.assertNotIn("Ares", self.store.team_member_names())
        self.recycle()

    def test_a_move_or_another_registration_keeps_the_member(self) -> None:
        self.member("Ares")
        self.join("Ares")
        self.store.leave_session(session_id="s-ares")
        self.store.remove_managed_member(topic="alpha", name="Ares")  # a move, or a failed add
        self.assert_exists()
        self.member("Ares")
        self.member("Ares", "beta")
        self.store.remove_managed_member(topic="alpha", name="Ares", retire=True)
        self.assertEqual(self.store.get_session("s-ares")["state"], "retired")

    def test_removal_leaves_a_session_of_another_team(self) -> None:
        self.member("Ares")
        self.join("Ares", topic="beta")
        self.store.remove_managed_member(topic="alpha", name="Ares", retire=True)
        self.assert_exists()


class TestInheritance(Case):
    def unread(self, name: str, topic: str) -> list[str]:
        res = self.store.unread(agent=name, topics=[topic], include_fyi=True)
        return [m["subject"] for m in res["messages"]]

    def send(self, to: str, subject: str, topic: str = "alpha") -> None:
        self.store.send_message(topic=topic, sender="Boss", to=[to], kind="note", subject=subject, body="b")

    def test_mail(self) -> None:
        for name in ("Boss", "Ares", "Ares.fix"):
            for topic in ("alpha", "beta"):
                self.join(name, topic=topic)
        with self.store._tx(write=True) as conn:  # mail in a team where the name has no cursor
            conn.execute("DELETE FROM cursors WHERE topic = 'beta'")
        for to in ("Ares", "Ares.fix"):
            for topic in ("alpha", "beta"):
                self.send(to, "old", topic)
                self.assertEqual(self.unread(to, topic), ["old"])
        self.store.leave_session(session_id="s-ares", done_status="finished")
        self.recycle()
        self.send("Ares", "new")  # between the add and the join
        self.join("Ares", "s-new")
        self.join("Ares", "s-new", "beta")
        self.assertEqual(self.unread("Ares", "alpha"), ["new"])
        self.assertEqual(self.unread("Ares", "beta"), [])
        self.assertEqual(self.unread("Ares.fix", "alpha"), [])
        self.assertEqual(self.unread("Ares.fix", "beta"), [])

    def test_a_name_never_used_gets_no_cursor(self) -> None:
        self.recycle("Apollo")
        with self.store._tx(write=False) as conn:
            self.assertIsNone(conn.execute("SELECT 1 FROM cursors WHERE agent = 'apollo'").fetchone())

    def test_conversation(self) -> None:
        self.retired()
        self.assertEqual(self.store.cli_session(agent="Ares", cli="claude")["session_id"], "s-ares")
        self.recycle()
        self.assertIsNone(self.store.cli_session(agent="Ares", cli="claude"))
        # The old CLI, still running, does not speak for the new member.
        with self.assertRaisesRegex(UsageError, "replaced"):
            self.store.update_status(agent="Ares", session_id="s-ares", status="still here")

    def test_open_tasks_go_to_the_backlog(self) -> None:
        self.member("Ares")
        self.join("Ares")
        ids = [self.store.add_task(topic="alpha", title="t", owner=o, assigner="Boss")["id"] for o in ("Ares", "Ares.fix")]
        self.store.leave_session(session_id="s-ares")
        self.store.remove_managed_member(topic="alpha", name="Ares", retire=True)
        self.recycle()
        with self.store._tx(write=False) as conn:
            for i in ids:
                row = conn.execute("SELECT state, owner FROM tasks WHERE id = ?", (i,)).fetchone()
                self.assertEqual((row["state"], row["owner"]), ("backlog", ""))

    def test_alerts_limits_and_marks(self) -> None:
        self.join("Ares")
        self.store.set_quiet(topic="alpha", agent="Ares", by="Boss")
        self.store.set_wip_limit(topic="alpha", agent="Ares", by="Boss", limit=2)
        self.store.leave_session(session_id="s-ares", done_status="finished")
        with self.store._tx(write=True) as conn:
            for agent, owner in (("ares", None), ("Ares.fix", None), (None, "Ares"), ("aresx", "Boss")):
                conn.execute("INSERT INTO alerts(topic, agent, kind, detail, created_at, owner) "
                             "VALUES ('alpha', ?, 'k', 'd', 1, ?)", (agent, owner))
        self.store.add_room_waiter(queue_name="q", who="Ares", topic="alpha")
        self.recycle()
        with self.store._tx(write=False) as conn:
            self.assertEqual([r["agent"] for r in conn.execute("SELECT agent FROM alerts WHERE resolved_at IS NULL")],
                             ["aresx"])
            for table in ("quiet_members", "wip_limits"):
                self.assertEqual(conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0, table)
        self.assertEqual(self.store.room_waiters(queue_name="q"), [])

    def test_only_that_name(self) -> None:
        for other in ("Ares2", "Ares-x"):
            self.join(other)
            self.send(other, "kept")
        self.retired()
        self.recycle()
        for other in ("Ares2", "Ares-x"):
            self.assertEqual(self.unread(other, "alpha"), ["kept"])
            self.assertIsNotNone(self.store.get_session(agent=other))

    def test_an_explicit_name_continues_the_old_one(self) -> None:
        self.retired()
        self.send("Ares", "old")
        self.member("Ares")
        self.assertEqual(self.unread("Ares", "alpha"), ["old"])
        self.assertIsNotNone(self.store.cli_session(agent="Ares", cli="claude"))


class TestProposal(Case):
    def propose(self, *answers: str, topic: str = "alpha") -> tuple[dict[str, Any], mock.Mock]:
        """`Managed._register_proposed` without a tmux server: the model's answers are given."""
        ask = mock.Mock(side_effect=answers)
        mg = SimpleNamespace(store=self.store, tmux=SimpleNamespace(session_name=lambda n: None), propose_name=ask)
        fields = {"cli": "claude", "role": "developer", "cwd": "/", "model": None, "proxy": None}
        m = Managed._register_proposed(mg, {"topic": topic}, fields, lambda text: None)  # type: ignore[arg-type]
        return m, ask

    def test_the_prompts_lists_and_the_check_agree(self) -> None:
        self.retired("Ares")
        self.join("Hermes")
        self.store.leave_session(session_id="s-hermes")  # sleeping
        self.join("Zeus", topic="beta")
        m, ask = self.propose("zeus", "Hermes", "Ares")
        self.assertEqual(m["name"], "Ares")
        _, names, rejected, others = ask.call_args_list[0].args
        self.assertEqual((names, others), (["Boss", "Hermes"], ["Zeus"]))
        self.assertEqual(rejected, ["zeus (taken)", "Hermes (taken)"])

    def test_a_team_whose_members_are_all_gone_needs_a_name(self) -> None:
        self.join("Iris", topic="beta")
        self.store.leave_session(session_id="s-iris", done_status="finished")
        with self.assertRaisesRegex(UsageError, "give the new member a name"):
            self.propose("Ares", topic="beta")

    def test_prompt(self) -> None:
        self.assertNotIn("Already taken", name_prompt("alpha", ["Boss"], []))
        text = name_prompt("alpha", ["Boss"], ["Zeus (taken)"], ["Zeus", "Iris"])
        self.assertIn("not one of these, and nothing else", text)
        self.assertIn("Already taken by other teams, do not use: Zeus, Iris.", text)
        self.assertIn("rejected: Zeus (taken).", text)


if __name__ == "__main__":
    unittest.main()
