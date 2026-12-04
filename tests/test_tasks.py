"""Task board: backlog items, kinds, PR links that close on merge, and the change history."""

from __future__ import annotations

import io
import sqlite3
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.daemon.github import GitHubWatcher
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import SCHEMA_VERSION, LocalStore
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

    def test_version_5_database_gains_kind_and_pr(self) -> None:
        self.store.add_task(topic="team-t", title="old", owner="Hector", assigner="Priam", notify=False)
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("ALTER TABLE tasks DROP COLUMN kind")
        conn.execute("ALTER TABLE tasks DROP COLUMN pr")
        conn.execute("PRAGMA user_version = 5")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)
        t = self.store.list_tasks(states=None)[0]
        self.assertEqual((t["kind"], t["pr"]), ("task", None))
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)


if __name__ == "__main__":
    unittest.main()
