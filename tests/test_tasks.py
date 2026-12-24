# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Task board: backlog items, kinds, PR links that close on merge, and the change history."""

from __future__ import annotations

import io
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.github import GitHubWatcher
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import UsageError
from test_github import FakeGitHub


class TestTasks(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def msg(self, *argv: str) -> tuple[int, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict("os.environ", {"CLAUDE_CODE_SESSION_ID": "p-sid"}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue() + err.getvalue()

    def test_move(self) -> None:
        self.store.create_topic("dest")
        self.store.join_session(session_id="m", agent="Boss", topics=["team-t"], role="manager")
        self.store.join_session(session_id="d", agent="Dev", topics=["dest"])
        for owner in ("Dev", "Priam", "Priam.child", None):
            self.store.add_task(topic="team-t", title="Review", owner=owner, assigner="Priam", notify=False)
        extra = self.store.add_task(topic="team-t", title="Next", owner="Priam", assigner="Priam", notify=False)
        self.store.move_tasks(task_ids=[extra["id"]], topic="dest", actor="Boss", owner="Dev")
        self.assertEqual(self.store.get_task(task_id=extra["id"])["owner_disp"], "Dev")
        before = self.store.get_task(task_id=1)
        move = self.store.move_tasks
        with self.assertRaisesRegex(UsageError, "manager"):
            move(task_ids=[1], topic="dest", actor="Priam")
        with self.assertRaisesRegex(UsageError, "missing"):
            move(task_ids=[1], topic="missing", actor="Boss")
        with self.assertRaisesRegex(UsageError, "--owner"):
            move(task_ids=[1, 2], topic="dest", actor="Boss")
        self.assertEqual(self.store.get_task(task_id=1), before)
        move(task_ids=[3], topic="dest", actor="Boss", backlog=True)
        rc, out = self.msg("task", "move", "1", "4", "--topic", "dest", "--as", "Boss")
        self.assertEqual(rc, 0, out)
        after = self.store.get_task(task_id=1)
        self.assertEqual(after["events"][:-1], before["events"])
        self.assertEqual(after["events"][-1]["actor"], "Boss")
        self.assertIn("team-t -> dest", after["events"][-1]["change"])
        for key in before.keys() - {"topic", "events", "updated_at"}:
            self.assertEqual(after[key], before[key])
        self.assertEqual(self.store.get_task(task_id=4)["topic"], "dest")
        move(task_ids=[2], topic="dest", actor="Boss", backlog=True)
        item = self.store.get_task(task_id=2)
        self.assertEqual((item["owner"], item["state"], item["ack_due_at"]), ("", "backlog", None))

    def test_move_closed_tasks_keeps_owner_and_state(self) -> None:
        self.store.create_topic("dest")
        self.store.join_session(session_id="m", agent="Boss", topics=["team-t"], role="manager")
        self.store.join_session(session_id="d", agent="Dev", topics=["dest"])
        for state in ("done", "cancelled"):
            for options in ({}, {"backlog": True}, {"owner": "Dev"}):
                with self.subTest(state=state, options=options):
                    closed, active = [
                        self.store.add_task(topic="team-t", title="Review", owner=owner,
                                            assigner="Boss", notify=False)["id"]
                        for owner in ("Gone", "Dev")
                    ]
                    self.store.update_task(task_id=closed, state=state, actor="Boss")
                    before = self.store.get_task(task_id=closed)
                    self.store.move_tasks(task_ids=[closed, active], topic="dest", actor="Boss", **options)
                    after = self.store.get_task(task_id=closed)
                    event = after["events"].pop()
                    self.assertEqual((event["actor"], event["change"]), ("Boss", "topic team-t -> dest"))
                    self.assertEqual(after, {**before, "topic": "dest", "updated_at": after["updated_at"]})
                    self.assertEqual(self.store.get_task(task_id=active)["state"],
                                     "backlog" if options.get("backlog") else "assigned")

    def test_move_owner_matches_update(self) -> None:
        self.store.create_topic("dest")
        self.store.join_session(session_id="m", agent="Boss", topics=["team-t"], role="manager")
        self.store.join_session(session_id="d", agent="Dev", topics=["dest"])
        for owner in (None, "Priam"):
            with self.subTest(owner=owner), mock.patch("dasteam.store.tasks.now_ts", return_value=1000):
                original, control = [
                    self.store.add_task(topic=team, title="Review", owner=owner, assigner="Boss",
                                        ack_minutes=3, notify=False)
                    for team in ("team-t", "dest")
                ]
                expected = self.store.update_task(task_id=control["id"], owner="Dev", actor="Boss")
                actual, = self.store.move_tasks(task_ids=[original["id"]], topic="dest", actor="Boss", owner="Dev")
                for field in ("owner", "state", "ack_due_at", "over_limit"):
                    self.assertEqual(actual[field], expected[field])
                for task in (expected, actual):
                    ack = self.store.ack_message(message_id=task["message_id"], agent="Dev")
                    self.assertEqual(ack["task_acked"], task["id"])

    def test_move_subagent_brief(self) -> None:
        self.store.create_topic("dest")
        self.store.join_session(session_id="m", agent="Boss", topics=["team-t"], role="manager")
        self.store.join_session(session_id="d", agent="Dev", topics=["dest"])
        complete = {"goal": "Review", "done": "Report", "cap": "10m"}
        for brief in ({"goal": "Review"}, complete):
            task = self.store.add_task(topic="team-t", title="Review", owner="Priam.child",
                                       assigner="Priam", brief=brief)
            tid = task["id"]
            if brief == complete:
                with self.assertRaisesRegex(UsageError, "sub-agent"):
                    self.store.move_tasks(task_ids=[tid], topic="dest", actor="Boss", owner="Dev")
                self.store.update_task(task_id=tid, state="done", actor="Priam")
            self.store.move_tasks(task_ids=[tid], topic="dest", actor="Boss", owner="Dev")
            moved = self.store.get_task(task_id=tid)
            self.assertEqual(moved["state"], "done" if brief == complete else "assigned")
            self.assertEqual(moved["brief"], brief)

    def test_backlog_item_is_assigned_later(self) -> None:
        t = self.store.add_task(topic="team-t", title="Parser drops comments", owner=None, assigner="Priam", kind="bug")
        self.assertEqual((t["state"], t["owner"], t["ack_due_at"], t["kind"]), ("backlog", "", None, "bug"))
        self.assertNotIn("message_id", t)
        self.assertEqual([x["id"] for x in self.store.list_tasks(states=["backlog"])], [t["id"]])
        self.assertEqual(self.store.list_tasks(states=["open"]), [])
        self.assertEqual(self.store.overdue_tasks(), [])
        with self.assertRaisesRegex(UsageError, "has no owner"):
            self.store.update_task(task_id=t["id"], state="in_progress", actor="Priam")

        # Giving it an owner assigns it: deadline, mail to the owner, history.
        u = self.store.update_task(task_id=t["id"], owner="Hector", actor="Priam")
        self.assertEqual(u["state"], "assigned")
        self.assertIsNotNone(u["ack_due_at"])
        mail = self.store.read_messages(ids=[u["message_id"]])[0]
        self.assertEqual((mail["to"], mail["task_id"]), (["Hector"], t["id"]))
        self.assertIn("[task #%d bug medium]" % t["id"], mail["subject"])
        self.store.ack_message(message_id=u["message_id"], agent="Hector", note="on it")
        events = [(e["actor"], e["change"]) for e in self.store.get_task(task_id=t["id"])["events"]]
        self.assertEqual(events, [
            ("Priam", "created (bug, medium), backlog"),
            ("Priam", "owner - -> Hector; state backlog -> assigned"),
            ("Hector", "acked: on it"),
        ])

    def test_filters_and_field_changes(self) -> None:
        a = self.store.add_task(topic="team-t", title="A", owner="Hector", assigner="Priam", kind="feature", notify=False)
        self.store.add_task(topic="team-t", title="B", owner=None, assigner="Priam", kind="chore")
        self.assertEqual([t["title"] for t in self.store.list_tasks(kind="feature", states=None)], ["A"])
        self.store.update_task(task_id=a["id"], priority="high", title="A2", kind="bug", pr="o/r#7", actor="Hector")
        self.store.update_task(task_id=a["id"], pr="", actor="Hector")
        t = self.store.get_task(task_id=a["id"])
        self.assertEqual((t["priority"], t["title"], t["kind"], t["pr"]), ("high", "A2", "bug", None))
        self.assertEqual(t["events"][-2]["change"], "kind feature -> bug; priority medium -> high; title changed; PR o/r#7")
        self.assertEqual(t["events"][-1]["change"], "PR link removed")
        before = len(t["events"])
        self.store.update_task(task_id=a["id"], priority="high", actor="Hector")  # no change, no event
        self.assertEqual(len(self.store.get_task(task_id=a["id"])["events"]), before)

    def test_a_watched_merge_marks_linked_tasks_done(self) -> None:
        gh = FakeGitHub()
        watcher = GitHubWatcher(self.store, interval_s=0.0, fetch=gh.get)
        t = self.store.add_task(topic="team-t", title="Ship it", owner="Priam", assigner="Priam", pr="o/r#7")
        other = self.store.add_task(topic="team-t", title="Done already", owner="Priam", assigner="Priam", pr="o/r#7")
        self.store.update_task(task_id=other["id"], state="cancelled", actor="Priam")
        self.store.add_pr_watch(repo="o/r", number=7, agent="Priam", topic="team-t")
        watcher.poll_once()
        gh.pr.update(state="closed", merged=True)
        sent, _ = watcher.poll_once()
        self.assertEqual([m["subject"] for m in sent], [f"PR o/r#7 merged; watch removed; done: task #{t['id']}"])
        done = self.store.get_task(task_id=t["id"])
        self.assertEqual((done["state"], done["events"][-1]["actor"], done["events"][-1]["change"]),
                         ("done", "dasteam.github", "done: PR o/r#7 merged"))
        self.assertEqual(self.store.get_task(task_id=other["id"])["state"], "cancelled")

    def test_cli(self) -> None:
        rc, out = self.msg("task", "add", "--title", "Flaky test", "--kind", "bug", "--pr", "https://github.com/O/R/pull/9")
        self.assertEqual(rc, 0, out)
        self.assertEqual(out.strip(), "task #1 -> backlog [bug medium]")
        rc, out = self.msg("task", "list", "--state", "backlog")
        self.assertIn("#1 [backlog     medium] -              bug: Flaky test  (o/r#9)", out)
        rc, out = self.msg("task", "update", "1", "--owner", "Hector")
        self.assertEqual(rc, 0, out)
        self.assertRegex(out, r"task #1 \[assigned\] owner=Hector msg=#\d+")
        rc, out = self.msg("task", "show", "1")
        self.assertIn("Priam: created (bug, medium), backlog, PR o/r#9", out)
        self.assertIn("Priam: owner - -> Hector; state backlog -> assigned", out)
        self.assertEqual(self.msg("task", "update", "1", "--pr", "o/r#1", "--no-pr")[0], 64)

if __name__ == "__main__":
    unittest.main()
