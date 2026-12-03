"""Tests for the team-to-team channel: routing to managers, replies, errors, CLI, daemon, schema migration."""

from __future__ import annotations

import io
import os
import sqlite3
import tempfile
import threading
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from dasteam.adapters.stop_hook import evaluate_stop_hook
from dasteam.cli import run_cli as meta_cli
from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.client import RemoteStore
from dasteam.store.db import SCHEMA_SQL, SCHEMA_VERSION, LocalStore
from dasteam.util import EX_USAGE, UsageError


class TestTeamChannel(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        s = self.store
        for t in ("perf", "rust", "empty"):
            s.create_topic(t, "")
        s.join_session(session_id="athens", agent="Athens", topics=["perf"], role="manager", cli="claude")
        s.join_session(session_id="hector", agent="Hector", topics=["perf"], cli="claude")
        s.join_session(session_id="loki", agent="Loki", topics=["rust"], role="manager", cli="claude")
        s.join_session(session_id="rob", agent="Rob", topics=["rust"], cli="claude")
        s.join_session(session_id="ed", agent="Ed", topics=["empty"], cli="claude")
        # A manager's sub-agent is not a manager of the team.
        with self.assertRaises(UsageError):
            s.join_session(session_id="loki-sub", agent="Loki.sub", topics=["rust"], role="manager")
        s.join_session(session_id="loki-sub", agent="Loki.sub", topics=["rust"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def _count(self) -> int:
        return self.store.query_sql("SELECT COUNT(*) AS n FROM messages")[0]["n"]

    def test_send_reaches_manager_and_reply_returns(self) -> None:
        s = self.store
        m = s.send_team_message(topic="perf", sender="Hector", team="rust", kind="question", body="Is the API stable?")
        self.assertEqual((m["topic"], m["origin_topic"]), ("rust", "perf"))
        self.assertEqual((m["to"], m["cc"]), (["Loki"], []))

        # Wakes the destination manager's ordinary manager-mode listener; counts for its Stop hook.
        self.assertEqual(s.unread(agent="Loki", topics=["rust"], mode="manager")["actionable_count"], 1)
        s.register_listener(listener_id="l-loki", agent="Loki", topics=["rust"], session_id="loki", pid=os.getpid())
        self.assertEqual(evaluate_stop_hook("claude", {"session_id": "loki"}, self.cfg)["decision"], "block")
        got = s.check_inbox(agent="Loki", topics=["rust"], mode="manager", session_id="loki")
        self.assertEqual([x["id"] for x in got["messages"]], [m["id"]])
        self.assertIsNone(evaluate_stop_hook("claude", {"session_id": "loki"}, self.cfg))
        # A member of the destination team is not woken by it.
        self.assertEqual(s.unread(agent="Rob", topics=["rust"])["actionable_count"], 0)

        # A reply needs no team: it goes to the origin team's manager, the original sender copied.
        r = s.send_team_message(topic="rust", sender="Loki", kind="answer", body="Yes, stable.", reply_to=m["id"])
        self.assertEqual((r["topic"], r["origin_topic"]), ("perf", "rust"))
        self.assertEqual((r["to"], r["cc"]), (["Athens"], ["Hector"]))
        self.assertEqual(r["thread_id"], m["thread_id"])
        self.assertEqual(s.unread(agent="Athens", topics=["perf"], mode="manager")["actionable_count"], 1)
        hector = s.unread(agent="Hector", topics=["perf"], include_fyi=True)
        self.assertEqual((hector["actionable_count"], hector["passive_count"]), (0, 1))

        # Thread, digest and topic-filtered search show both directions from either team.
        self.assertEqual([x["id"] for x in s.get_thread(r["id"])], [m["id"], r["id"]])
        for team, peer in (("perf", "rust"), ("rust", "perf")):
            rows = s.digest(topic=team)
            self.assertEqual([(x["thread_id"], x["msg_count"], x["peer"]) for x in rows], [(m["id"], 2, peer)])
            self.assertEqual(len(s.search_messages(query="stable OR API", topic=team)), 2)

    def test_failures_send_nothing(self) -> None:
        s = self.store
        cases = [
            ("nosuch", "does not exist"),
            ("empty", "no active manager"),
            ("perf", "your own topic"),
        ]
        for team, needle in cases:
            with self.assertRaisesRegex(UsageError, needle):
                s.send_team_message(topic="perf", sender="Hector", team=team, kind="note", body="x")
        s.archive_topic("empty")
        with self.assertRaisesRegex(UsageError, "archived"):
            s.send_team_message(topic="perf", sender="Hector", team="empty", kind="note", body="x")
        # A retired manager no longer receives.
        s.leave_session(session_id="loki")
        with self.assertRaisesRegex(UsageError, "no active manager"):
            s.send_team_message(topic="perf", sender="Hector", team="rust", kind="note", body="x")
        # A recipient-less reply to an ordinary message is the ordinary missing-recipient error.
        plain = s.send_message(topic="perf", sender="Hector", to=["Athens"], kind="note", body="x")
        with self.assertRaisesRegex(UsageError, "must specify at least one recipient"):
            s.send_team_message(topic="perf", sender="Athens", kind="note", body="y", reply_to=plain["id"])
        self.assertEqual(self._count(), 1)

    def test_cli_send_and_reply(self) -> None:
        h = ["--home", str(self.home)]
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(msg_cli(h + ["--session", "hector", "send", "--team", "rust", "-k", "question", "API?"]), 0)
        self.assertRegex(out.getvalue().strip(), r"^sent #1 \[rust:1\] to Loki$")

        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(msg_cli(h + ["--session", "loki", "check"]), 0)
        self.assertIn("Hector@perf -> Loki (question): API?", out.getvalue())

        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(msg_cli(h + ["--session", "loki", "send", "--re", "1", "stable"]), 0)
            self.assertEqual(msg_cli(h + ["--session", "athens", "digest"]), 0)
        lines = out.getvalue().strip().splitlines()
        self.assertEqual(lines[0], "sent #2 [perf:1] to Athens cc:Hector")
        self.assertIn("team=rust", lines[1])

        for argv, needle in (
            (["send", "--team", "empty", "x"], "no active manager"),
            (["send", "--team", "rust", "--to", "Rob", "x"], "--team excludes"),
        ):
            err = io.StringIO()
            with redirect_stderr(err):
                self.assertEqual(msg_cli(h + ["--session", "hector"] + argv), EX_USAGE)
            self.assertEqual(len(err.getvalue().strip().splitlines()), 1)
            self.assertIn(needle, err.getvalue())

    def test_daemon_parity(self) -> None:
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th.start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            m = remote.send_team_message(topic="perf", sender="Hector", team="rust", kind="note", body="via bridge")
            self.assertEqual((m["topic"], m["to"]), ("rust", ["Loki"]))
            with self.assertRaisesRegex(UsageError, "no active manager"):
                remote.send_team_message(topic="perf", sender="Hector", team="empty", kind="note", body="x")
        finally:
            srv.shutdown()
            srv.server_close()

    def test_alerts_filter_by_team(self) -> None:
        s = self.store
        for topic, key in (("perf", "a"), ("rust", "b"), (None, "c")):
            s.create_alert(kind="listener_dead", detail=key, topic=topic, dedup_key=key)
        details = lambda **kw: sorted(a["detail"] for a in s.list_alerts(**kw))
        self.assertEqual(details(), ["a", "b", "c"])
        self.assertEqual(details(topics=["rust"]), ["b", "c"])
        self.assertEqual(details(topics=["Rust"]), ["b", "c"])
        self.assertEqual(details(topics=["perf", "rust"]), ["a", "b", "c"])
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(meta_cli(["--home", str(self.home), "alerts", "--topic", "perf"]), 0)
        self.assertNotIn(" b", out.getvalue())


class TestSchemaMigration(unittest.TestCase):
    """A version-1 database gains `origin_topic` in place, and version-1 code keeps working on it."""

    V1_SQL = SCHEMA_SQL.replace("    origin_topic TEXT REFERENCES topics(name),\n", "")
    V1_INSERT = (
        "INSERT INTO messages(topic, seq, sender, sender_disp, kind, priority, subject, body,"
        " reply_to, thread_id, task_id, job_id, broadcast, created_at)"
        " VALUES ('old', ?, 'a', 'A', 'note', 'normal', 's', 'b', NULL, 0, NULL, NULL, 0, 0)"
    )

    def test_v1_database_migrates_and_v1_code_still_works(self) -> None:
        self.assertNotEqual(self.V1_SQL, SCHEMA_SQL)
        with tempfile.TemporaryDirectory() as tmp:
            cfg = load_config(home=Path(tmp) / "dasteam", allow_unsafe_fs=True)
            cfg.db_path.parent.mkdir(parents=True)
            old = sqlite3.connect(cfg.db_path, isolation_level=None)
            old.execute("PRAGMA journal_mode = WAL")
            old.executescript(self.V1_SQL)
            old.execute("PRAGMA user_version = 1")
            old.execute("INSERT INTO topics(name, display, description, created_at) VALUES ('old', 'old', '', 0)")
            old.execute(self.V1_INSERT, (1,))

            store = LocalStore(cfg)
            try:
                cols = {r["name"] for r in store.query_sql("PRAGMA table_info(messages)")}
                self.assertIn("origin_topic", cols)
                self.assertEqual(store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
                self.assertIsNone(store.read_messages([1])[0]["origin_topic"])
                # Reopening is a no-op.
                LocalStore(cfg).close()

                # Version-1 code on the migrated file: its schema script and its inserts still run.
                old.executescript(self.V1_SQL)
                old.execute(self.V1_INSERT, (2,))
                self.assertEqual(old.execute("SELECT COUNT(*) FROM messages").fetchone()[0], 2)
                self.assertEqual(old.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION)
            finally:
                old.close()
                store.close()


if __name__ == "__main__":
    unittest.main()
