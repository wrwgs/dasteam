# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for SQLite WAL+FTS5 store, msg CLI, cache-warmth gating, artifacts, and HTTP+SSE daemon."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.msg.service import wait_for_mail
from dasteam.store.client import RemoteStore
from dasteam.store.db import MIGRATION_FLOOR, SCHEMA_VERSION, LocalStore
from dasteam.util import EX_USAGE, StoreBusy, UsageError, host_name


class TestStoreAndMsg(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "dasteam"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_a_new_store_is_current_and_one_below_the_floor_is_refused(self) -> None:
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        self.store.close()
        for version in (MIGRATION_FLOOR - 1, 0):  # 0 with tables: a store from before versions
            with self.subTest(version=version):
                conn = sqlite3.connect(self.cfg.db_path)
                conn.execute(f"PRAGMA user_version = {version}")
                conn.commit()
                conn.close()
                with self.assertRaisesRegex(RuntimeError, f"at schema version {version}, below {MIGRATION_FLOOR}, "
                                                          "the oldest this dasteam opens: open it once with a dasteam from before"):
                    LocalStore(self.cfg)
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute(f"PRAGMA user_version = {MIGRATION_FLOOR}")
        conn.commit()
        conn.close()
        self.store = LocalStore(self.cfg)  # at the floor: opened as it is
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)

    def test_a_new_store_opened_by_several_at_once_is_current_for_each(self) -> None:
        """The roles of `serve` open a new home's store together: none may find it half created."""
        failed: list[Exception] = []

        def open_it(cfg, gate: threading.Barrier) -> None:
            gate.wait(timeout=30)
            try:
                LocalStore(cfg).close()
            except Exception as e:
                failed.append(e)

        for i in range(10):
            cfg = load_config(home=Path(self.tmp.name) / f"new-{i}", allow_unsafe_fs=True)
            gate = threading.Barrier(4)
            threads = [threading.Thread(target=open_it, args=(cfg, gate)) for _ in range(4)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
        self.assertEqual(failed, [])

    def test_migrate_50_to_51_adds_approval_msg_id_and_lapses_ended_pending_rows(self) -> None:
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        try:
            # Simulate a schema v50 database (jobs table without approval_msg_id) with ended and active pending rows.
            conn.execute("PRAGMA foreign_keys = OFF")
            conn.execute("DROP TABLE jobs")
            conn.execute(
                """
                CREATE TABLE jobs (
                    id TEXT PRIMARY KEY, queue_name TEXT NOT NULL, who TEXT NOT NULL,
                    team TEXT NOT NULL DEFAULT 'default', prio TEXT NOT NULL, label TEXT NOT NULL,
                    state TEXT NOT NULL, manifest TEXT NOT NULL, notify_to TEXT, notify_topic TEXT,
                    notify_on TEXT NOT NULL DEFAULT 'terminal', cancel_requested INTEGER NOT NULL DEFAULT 0,
                    cancel_shards_json TEXT NOT NULL DEFAULT '[]', approval TEXT, approved_by TEXT,
                    busy_admission TEXT, created_at REAL NOT NULL, started_at REAL, ended_at REAL,
                    archived INTEGER NOT NULL DEFAULT 0, submitted TEXT, tree_unusable TEXT
                )
                """
            )
            for jid, state, approval in (
                ("j-old", "done", "pending"),
                ("j-fail", "failed", "pending"),
                ("j-cancel", "cancelled", "pending"),
                ("j-queued", "queued", "pending"),
                ("j-running", "running", "pending"),
                ("j-approved", "done", "approved"),
            ):
                conn.execute(
                    "INSERT INTO jobs(id, queue_name, who, team, prio, label, state, manifest, approval, created_at) "
                    "VALUES (?, 'default', 'Hector', 't', 'high', ?, ?, '{\"shards\": []}', ?, 1.0)",
                    (jid, jid, state, approval),
                )
            msg_count_before = conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            conn.execute("ALTER TABLE shard_history DROP COLUMN cpu_contended")
            conn.execute("PRAGMA user_version = 50")
            conn.commit()
        finally:
            conn.close()

        self.store = LocalStore(self.cfg)
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        self.assertIn("cpu_contended", {r["name"] for r in self.store.query_sql("PRAGMA table_info(shard_history)")})
        for jid in ("j-old", "j-fail", "j-cancel"):
            job = self.store.get_job(jid)
            self.assertIsNotNone(job)
            self.assertEqual(job["approval"], "lapsed")
            rows = self.store.query_sql(f"SELECT approval_msg_id FROM jobs WHERE id = '{jid}'")
            self.assertIsNone(rows[0]["approval_msg_id"])
        for jid in ("j-queued", "j-running"):
            job = self.store.get_job(jid)
            self.assertIsNotNone(job)
            self.assertEqual(job["approval"], "pending")
            rows = self.store.query_sql(f"SELECT approval_msg_id FROM jobs WHERE id = '{jid}'")
            self.assertIsNone(rows[0]["approval_msg_id"])
        self.assertEqual(self.store.get_job("j-approved")["approval"], "approved")
        self.assertEqual(self.store.query_sql("SELECT COUNT(*) AS n FROM messages")[0]["n"], msg_count_before)

    def test_migrate_54_to_55_keys_managed_teams_by_topic_and_keeps_their_rows(self) -> None:
        for topic in ("alpha", "beta"):
            self.store.create_topic(topic)
        self.store.close()
        conn = sqlite3.connect(self.cfg.db_path)
        try:  # the table of schema 54: one team per host
            conn.execute("DROP TABLE managed_teams")
            conn.execute(
                "CREATE TABLE managed_teams (host TEXT PRIMARY KEY, topic TEXT NOT NULL UNIQUE REFERENCES topics(name), "
                "socket TEXT NOT NULL, prompt_template TEXT, resume_template TEXT, reset_template TEXT, "
                "bridge_token TEXT NOT NULL, bridge_url TEXT, created_at REAL NOT NULL)")
            conn.execute("INSERT INTO managed_teams VALUES ('h1', 'alpha', 'dasteam', 'p', 'r', 's', 'tok', "
                         "'http://127.0.0.1:8767', 5.0)")
            conn.execute("PRAGMA user_version = 54")
            conn.commit()
        finally:
            conn.close()

        self.store = LocalStore(self.cfg)
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
        self.assertEqual(self.store.managed_team(topic="alpha"), {
            "host": "h1", "topic": "alpha", "socket": "dasteam", "prompt_template": "p", "resume_template": "r",
            "reset_template": "s", "bridge_token": "tok", "bridge_url": "http://127.0.0.1:8767", "created_at": 5.0})
        self.store.create_managed_team(host="h1", topic="beta", socket="dasteam-beta", bridge_token="t2")
        self.assertEqual([t["topic"] for t in self.store.list_managed_teams()], ["alpha", "beta"])

    def test_an_explicit_home_is_not_redirected_by_the_ambient_url(self) -> None:
        # A command given --home must use that store even where DASTEAM_URL points at a
        # daemon (a remote worker's environment); only an explicit url, or the home's own
        # config, makes the named home remote.
        from unittest import mock

        with mock.patch.dict("os.environ", {"DASTEAM_URL": "http://127.0.0.1:9"}):
            self.assertIsNone(load_config(home=self.home).url)
            self.assertEqual(load_config(home=self.home, url="http://h:1").url, "http://h:1")
            self.assertEqual(load_config().url, "http://127.0.0.1:9")
            (self.home / "config.toml").write_text('url = "http://own:2"\n', encoding="utf-8")
            self.assertEqual(load_config(home=self.home).url, "http://own:2")
            out, err = io.StringIO(), io.StringIO()
            with redirect_stdout(out), redirect_stderr(err):
                (self.home / "config.toml").unlink()
                rc = msg_cli(["--home", str(self.home), "topic", "create", "local-only"])
            self.assertEqual(rc, 0, err.getvalue())
        self.assertIn("local-only", [t["name"] for t in self.store.list_topics()])

    def test_anchor_keeps_wal_across_connection_churn(self) -> None:
        # Closing the last connection to a WAL database checkpoints and deletes the
        # WAL under an exclusive lock; the store's anchor connection prevents that.
        wal = Path(f"{self.cfg.db_path}-wal")
        self.store.create_topic("churn", "")
        conn = sqlite3.connect(self.cfg.db_path)
        conn.execute("SELECT name FROM topics").fetchall()
        conn.close()
        self.assertTrue(wal.exists())
        self.store.close()
        self.assertFalse(wal.exists())

    def test_locked_store_raises_store_busy(self) -> None:
        self.store.busy_timeout_s = 0.1
        holder = sqlite3.connect(self.cfg.db_path, isolation_level=None)
        try:
            holder.execute("BEGIN EXCLUSIVE")
            with self.assertRaises(StoreBusy):
                self.store.create_topic("blocked", "")
            holder.execute("ROLLBACK")
        finally:
            holder.close()
        self.assertEqual(self.store.create_topic("blocked", "")["name"], "blocked")

    def test_topics_strict_and_send_thread_search_ack(self) -> None:
        # Sending to nonexistent topic fails cleanly
        with self.assertRaises(UsageError):
            self.store.send_message(topic="typo-topic", sender="Alice", to=["Bob"], kind="note", body="hi")

        self.store.create_topic("sprint-1", "test sprint")
        self.store.join_session(session_id="s-alice", agent="Alice", topics=["sprint-1"], cli="claude")
        self.store.join_session(session_id="s-bob", agent="Bob", topics=["sprint-1"], cli="codex")

        # kind=status refused
        with self.assertRaises(UsageError):
            self.store.send_message(topic="sprint-1", sender="Alice", to=["Bob"], kind="status", body="working")

        # Task creation notifies Bob and links task_id
        task = self.store.add_task(
            topic="sprint-1", title="Fix memory leak", owner="Bob", assigner="Alice", priority="high"
        )
        self.assertEqual(task["state"], "assigned")
        msg_id = task["message_id"]

        # Bob checks inbox -> receives 1 actionable message
        inbox = self.store.check_inbox(agent="Bob", topics=["sprint-1"], session_id="s-bob")
        self.assertEqual(len(inbox["messages"]), 1)
        self.assertEqual(inbox["messages"][0]["id"], msg_id)

        # Bob sends non-waking ACK -> task transitions to acked, Alice gets 0 unread messages!
        ack = self.store.ack_message(message_id=msg_id, agent="Bob", note="starting now", session_id="s-bob")
        self.assertEqual(ack["task_acked"], task["id"])
        tasks = self.store.list_tasks(topic="sprint-1", owner="Bob", states=["acked"])
        self.assertEqual(len(tasks), 1)
        alice_unread = self.store.unread(agent="Alice", topics=["sprint-1"], session_id="s-alice")
        self.assertEqual(alice_unread["actionable_count"], 0)

        # Reply thread + FTS5 search
        r1 = self.store.send_message(
            topic="sprint-1",
            sender="Bob",
            to=["Alice"],
            kind="result",
            reply_to=msg_id,
            body="Fixed the slab allocator leak in parser.rs",
        )
        thread = self.store.get_thread(r1["id"])
        self.assertEqual([m["id"] for m in thread], [msg_id, r1["id"]])

        hits = self.store.search_messages(query="allocator", topic="sprint-1")
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["id"], r1["id"])

        # Digest (CTE query without aggregate-in-subquery)
        dig = self.store.digest(topic="sprint-1", since_s=3600.0)
        self.assertEqual(len(dig), 1)
        self.assertEqual(dig[0]["msg_count"], 2)
        self.assertEqual(dig[0]["last_sender"], "Bob")
        self.assertEqual(dig[0]["last_kind"], "result")

        # Listener-only agent (without `msg join`) still appears in `who()`
        self.store.register_listener(
            listener_id="codex-watch-test-1", agent="Aeneas", topics=["sprint-1"], pid=1
        )
        roster = self.store.who(topic="sprint-1", include_all=True)
        self.assertTrue(any(r["agent_key"] == "aeneas" and r["state"] == "listening" for r in roster))

    def test_roster_after_restart_ignores_previous_listener_heartbeats(self) -> None:
        self.store.create_topic("work")
        # Simulate duplicate active rows from a database created before takeovers.
        for sid, agent in (("first", "Alice"), ("replacement", "Other")):
            self.store.join_session(session_id=sid, agent=agent, topics=["work"], status=sid)
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET agent = 'alice', agent_disp = 'Alice' WHERE session_id = 'replacement'")
        self.store.register_listener(listener_id="old", session_id="first", agent="Alice", topics=["work"])
        self.store.heartbeat_listener(listener_id="old")
        for legacy in (False, True):
            if legacy:
                with self.store._tx(write=True) as conn:
                    conn.execute("UPDATE sessions SET joined_at = NULL")
            for filters in ({}, {"name": "Alice"}, {"topic": "work", "include_all": True}):
                [row] = self.store.who(**filters)
                self.assertEqual(row["status"], "replacement")
                self.assertFalse(row["listening"])
        self.store.join_session(session_id="first", agent="Alice", topics=["work"], status="explicitly rejoined")
        self.assertEqual(self.store.who()[0]["status"], "explicitly rejoined")

    def test_join_transfers_name_and_mailbox(self) -> None:
        self.store.create_topic("work")
        self.store.join_session(session_id="old", agent="Alice", topics=["work"])
        self.store.register_listener(listener_id="watch", session_id="old", agent="Alice", topics=["work"])
        self.store.set_stop_hook_state("old", 1, 0, 1)
        self.store.join_session(session_id="helper", agent="Alice.helper", topics=[])
        self.store.send_message(topic="work", sender="Bob", to=["Alice"], kind="note", body="pending")
        self.store.join_session(session_id="new", agent="ALICE", topics=["work"], status="new status")
        self.assertIsNone(self.store.get_session("old"))
        self.assertIsNone(self.store.get_stop_hook_state("old"))
        self.assertFalse(self.store.heartbeat_listener("watch")["ok"])
        self.assertEqual(self.store.get_session("helper")["state"], "active")
        with self.assertRaisesRegex(UsageError, "replaced"):
            self.store.update_status(agent="Alice", session_id="old", status="late")
        with self.assertRaisesRegex(UsageError, "replaced"):
            self.store.register_listener(listener_id="late", session_id="old", agent="Alice", topics=["work"])
        with self.assertRaisesRegex(UsageError, "replaced"):
            self.store.check_inbox(agent="Alice", topics=["work"], session_id="old")
        with self.assertRaisesRegex(UsageError, "replaced"):
            self.store.leave_session(session_id="old")
        self.assertEqual(self.store.get_session("new")["status"], "new status")
        batch = self.store.check_inbox(agent="Alice", topics=["work"], session_id="new")
        self.assertEqual([m["body"] for m in batch["messages"]], ["pending"])
        self.store.register_listener(listener_id="new-watch", session_id="new", agent="Alice", topics=["work"])
        self.store.join_session(session_id="new", agent="Alice", topics=["work"])
        self.assertTrue(self.store.heartbeat_listener("new-watch")["ok"])

    def test_cold_context_deferral_and_dual_cursors(self) -> None:
        self.store.create_topic("t1")
        self.store.join_session(session_id="s-mgr", agent="Lead", topics=["t1"], role="manager")
        # Age Lead's last_turn_at so context is cold (>4 min)
        with self.store._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET last_turn_at = last_turn_at - 600 WHERE session_id = 's-mgr'")

        # Routine peer-to-peer message and --cc message should be passive while cold
        m_peer = self.store.send_message(
            topic="t1", sender="Dev1", to=["Dev2"], kind="note", body="routine peer chat"
        )
        m_cc = self.store.send_message(
            topic="t1", sender="Dev1", to=["Dev2"], cc=["Lead"], kind="note", body="cc fyi"
        )
        probe = self.store.unread(agent="Lead", topics=["t1"], mode="manager", session_id="s-mgr")
        self.assertEqual(probe["actionable_count"], 0)
        self.assertEqual(probe["passive_count"], 2)

        # Escalated kind ('block') wakes manager immediately even while cold!
        m_blk = self.store.send_message(
            topic="t1", sender="Dev1", to=["Dev2"], kind="block", body="CI broken on main"
        )
        inbox = self.store.check_inbox(agent="Lead", topics=["t1"], mode="manager", session_id="s-mgr")
        self.assertEqual([m["id"] for m in inbox["messages"]], [m_blk["id"]])
        self.assertEqual(inbox["passive_pending"], 2)

        # Dual cursor guarantees passive messages were NOT lost when actionable cursor advanced past them!
        fyi_inbox = self.store.check_inbox(
            agent="Lead", topics=["t1"], mode="manager", session_id="s-mgr", fyi_only=True
        )
        self.assertEqual([m["id"] for m in fyi_inbox["messages"]], [m_peer["id"], m_cc["id"]])

    def test_oversized_body_auto_offloads_to_artifact(self) -> None:
        self.store.create_topic("big")
        big_body = "x" * 6000
        m = self.store.send_message(topic="big", sender="Alice", to=["Bob"], kind="report", body=big_body)
        self.assertLess(len(m["body"]), 1500)
        self.assertEqual(len(m["artifacts"]), 1)
        art_path = Path(m["artifacts"][0]["resolved_path"])
        self.assertTrue(art_path.is_file())
        self.assertEqual(art_path.read_text(encoding="utf-8"), big_body)

    def test_wait_burst_coalescing_and_in_process_heartbeat(self) -> None:
        self.store.create_topic("burst")
        self.store.join_session(session_id="s-w", agent="Worker", topics=["burst"])

        def _sender() -> None:
            time.sleep(0.15)
            for i in range(3):
                self.store.send_message(
                    topic="burst", sender="Lead", to=["Worker"], kind="note", body=f"msg {i}"
                )
                time.sleep(0.05)

        t = threading.Thread(target=_sender)
        t.start()
        rc, batch = wait_for_mail(
            self.store,
            self.cfg,
            agent="Worker",
            topics=["burst"],
            session_id="s-w",
            timeout_s=5.0,
            debounce_s=0.25,
            max_debounce_s=1.0,
            heartbeat_interval_s=0.1,
            poll_interval_s=0.05,
        )
        t.join()
        self.assertEqual(rc, 0)
        self.assertEqual(len(batch["messages"]), 3)
        # Listener cleanly unregistered on exit
        self.assertEqual(len(self.store.active_listeners(agent="Worker")), 0)

    def test_one_listener_per_session(self) -> None:
        import io
        import json
        import os
        from contextlib import redirect_stderr, redirect_stdout
        from unittest import mock

        from dasteam.msg.cli import run_cli
        from dasteam.msg.service import _stdout_pipe_closed
        from dasteam.platform.metrics import process_table

        self.store.create_topic("one")
        self.store.create_topic("two")
        self.store.join_session(session_id="s-1", agent="Worker", topics=["one"])
        # A listener already runs for the session (this live process stands in for it).
        self.store.register_listener(listener_id="first", agent="Worker", topics=["one"], mode="direct",
                                     session_id="s-1", host=host_name(), pid=os.getpid())
        # A second wait queues behind it (here it ends at its timeout) and leaves the live listener alone.
        started = time.monotonic()
        rc, _ = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one"], session_id="s-1",
                              timeout_s=0.3, poll_interval_s=0.05)
        self.assertEqual(rc, 2)
        self.assertGreaterEqual(time.monotonic() - started, 0.3)
        self.assertEqual([l["listener_id"] for l in self.store.active_listeners(session_id="s-1")], ["first"])

        # With one wait queued, a further one is refused (exit 4): stderr in text mode, JSON with --json.
        self.assertEqual(self.store.claim_listener(listener_id="queued", agent="Worker", topics=["one"], session_id="s-1",
                                                   pid=os.getpid())["status"], "queued")
        started = time.monotonic()
        rc, res = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one"], session_id="s-1",
                                timeout_s=5.0, poll_interval_s=0.05)
        self.assertEqual((rc, res["listener"]["listener_id"], res["queue_full"]), (4, "first", True))  # leaves at once
        self.assertLess(time.monotonic() - started, 2.0)
        self.assertEqual([l["listener_id"] for l in self.store.active_listeners(session_id="s-1")], ["first"])

        # A session-less `--as` wait also sees the live session listener.
        rc_nosid, res_nosid = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one"], session_id=None,
                                            timeout_s=5.0, poll_interval_s=0.05)
        self.assertEqual((rc_nosid, res_nosid["listener"]["listener_id"]), (4, "first"))
        err_buf = io.StringIO()
        with redirect_stderr(err_buf):
            cli_rc_txt = run_cli(["--home", str(self.cfg.home), "--as", "Worker", "--topic", "one", "wait", "--timeout", "5", "--status", "waiting on CI", "--free", "L6=1"])
        self.assertEqual(cli_rc_txt, 4)
        self.assertIn("a listener is live and another is queued to take over; do not arm more", err_buf.getvalue())
        buf = io.StringIO()
        with redirect_stdout(buf):
            cli_rc = run_cli(["--home", str(self.cfg.home), "--as", "Worker", "--topic", "one", "--json", "wait", "--timeout", "5", "--status", "waiting on CI", "--free", "L6=1"])
        self.assertEqual(cli_rc, 4)
        parsed = json.loads(buf.getvalue())
        self.assertTrue(parsed["already_listening"])
        self.assertEqual(parsed["listener"]["listener_id"], "first")
        self.store.release_listener_waiter(waiter_id="queued")

        # Escalating mode (`direct` -> `manager`) or adding a topic supersedes the narrower listener
        # cleanly instead of leaving two listeners racing.
        rc_sup, _ = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one", "two"], mode="manager",
                                  session_id="s-1", timeout_s=0.2, poll_interval_s=0.05)
        self.assertEqual(rc_sup, 2)
        self.assertEqual(self.store.active_listeners(agent="Worker"), [])  # narrower superseded, new unregistered on exit

        # Orphan detection: reparented process exits 3 immediately without consuming mail;
        # closed stdout pipe is also detected.
        with mock.patch("dasteam.msg.service.os.getppid", side_effect=[12345, 1]):
            rc_orp, res_orp = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one"], session_id="s-1",
                                            timeout_s=5.0, poll_interval_s=0.05)
        self.assertEqual((rc_orp, res_orp.get("orphaned")), (3, True))

        r_fd, w_fd = os.pipe()
        try:
            with os.fdopen(w_fd, "w") as w_f:
                with mock.patch("dasteam.msg.service.sys.stdout", w_f):
                    self.assertFalse(_stdout_pipe_closed())
                    os.close(r_fd)
                    r_fd = -1
                    self.assertTrue(_stdout_pipe_closed())
        finally:
            if r_fd >= 0:
                os.close(r_fd)

        # Idle DB/WAL stat short-circuit skips redundant unread() reads while still waking on new mail.
        unread_calls = 0
        orig_unread = self.store.unread

        def _counting_unread(*a, **kw):
            nonlocal unread_calls
            unread_calls += 1
            return orig_unread(*a, **kw)

        with mock.patch.object(self.store, "unread", side_effect=_counting_unread):
            rc_idle, _ = wait_for_mail(self.store, self.cfg, agent="Worker", topics=["one"], session_id="s-1",
                                       timeout_s=0.85, poll_interval_s=0.3, heartbeat_interval_s=20.0)
        self.assertEqual(rc_idle, 2)
        self.assertEqual(unread_calls, 1)  # probed once, then skipped unchanged polls until timeout

        # Zero-fork Linux /proc process_table finds this process cleanly.
        pids = {p for p, _, _, _ in process_table()}
        self.assertIn(os.getpid(), pids)

    def test_readonly_sql_blocks_mutations(self) -> None:
        self.store.create_topic("ro-test")
        rows = self.store.query_sql("SELECT name FROM topics")
        self.assertEqual(rows, [{"name": "ro-test"}])
        with self.assertRaises(sqlite3.OperationalError):
            self.store.query_sql("DELETE FROM topics")

    def test_cli_strict_flags_and_a_round_trip(self) -> None:
        # Unknown flag exits 64 with crisp 1-line error
        err = io.StringIO()
        with redirect_stderr(err):
            with self.assertRaises(SystemExit) as cm:
                msg_cli(["--home", str(self.home), "send", "--to", "Bob", "--bogus", "hi"])
        self.assertEqual(cm.exception.code, EX_USAGE)
        self.assertLessEqual(len(err.getvalue().strip().splitlines()), 2)

        # Create topic + join + send + check via CLI
        out = io.StringIO()
        with redirect_stdout(out):
            rc = msg_cli(["--home", str(self.home), "topic", "create", "demo"])
            self.assertEqual(rc, 0)
            rc = msg_cli(["--home", str(self.home), "--as", "Alice", "--topic", "demo", "--session", "cli-1", "join"])
            self.assertEqual(rc, 0)
            rc = msg_cli([
                "--home", str(self.home), "--session", "cli-1",
                "send", "--to", "Alice", "--kind", "note", "hello world",
            ])
            self.assertEqual(rc, 0)
            rc = msg_cli(["--home", str(self.home), "--session", "cli-1", "check"])
            self.assertEqual(rc, 0)
        self.assertIn("hello world", out.getvalue())

    def test_daemon_http_and_unix_bridge(self) -> None:
        # TCP HTTP+SSE bridge
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        port = srv.server_address[1]
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th.start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{port}")
            remote.create_topic(name="bridge-t", description="via http")
            m = remote.send_message(
                topic="bridge-t", sender="MacHost", to=["Dev1"], kind="note", body="cross-boundary"
            )
            self.assertEqual(m["seq"], 1)
            hits = remote.search_messages(query="boundary", topic="bridge-t")
            self.assertEqual(len(hits), 1)
        finally:
            srv.shutdown()
            srv.server_close()

        # Unix domain socket bridge
        sock_p = Path(self.tmp.name) / "dasteam.sock"
        srv2, _ = start_daemon(self.cfg, unix_socket=sock_p)
        th2 = threading.Thread(target=srv2.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th2.start()
        try:
            remote2 = RemoteStore(self.cfg, f"unix://{sock_p}")
            topics = remote2.list_topics()
            self.assertTrue(any(t["name"] == "bridge-t" for t in topics))
        finally:
            srv2.shutdown()
            srv2.server_close()


    def test_mail_rules_hold_through_the_daemon(self) -> None:
        # The team's mail rules live in the store, so a remote client meets them too.
        self.store.create_topic("rules-t")
        self.store.join_session(session_id="m", agent="Mona", topics=["rules-t"], role="manager")
        self.store.join_session(session_id="a", agent="Arch", topics=["rules-t"], role="architect")
        self.store.join_session(session_id="d", agent="Dev", topics=["rules-t"], role="developer")
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        th = threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        th.start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            with self.assertRaisesRegex(UsageError, "Arch is low-traffic"):
                remote.send_message(topic="rules-t", sender="Dev", to=["Arch"], kind="note", body="fyi")
            with self.assertRaisesRegex(UsageError, "--new-task"):
                remote.send_message(topic="rules-t", sender="Mona", to=["Dev"], kind="request", body="port it")
            m = remote.send_message(topic="rules-t", sender="Mona", to=["Dev"], kind="request", body="port it",
                                    new_task="Port the walker")
            self.assertEqual(remote.get_task(task_id=m["task_id"])["owner_disp"], "Dev")
            self.assertEqual(remote.set_quiet(topic="rules-t", agent="Dev", by="Arch")["quiet"], True)
            self.assertTrue(next(r for r in remote.who(topic="rules-t") if r["agent"] == "Dev")["quiet"])
            remote.hold_queue_result(job_id="j1", queue_name="q", who="Dev", notify_to="Dev", notify_topic="rules-t",
                                     subject="[queue done] j1 x (1/1)", line="queue job j1 (x): done 1/1 in 3s")
            self.assertEqual([h["job_id"] for h in remote.held_queue_results(queue_name="q")], ["j1"])
            self.assertEqual(remote.release_queue_results(job_ids=["j1"]), 1)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_pipe_read_end_closed(self) -> None:
        import os
        import select
        from types import SimpleNamespace
        from unittest import mock

        from dasteam.msg.service import _stdout_pipe_closed
        from dasteam.platform import process as platform_process
        from dasteam.platform.process import pipe_read_end_closed

        # Non-fd stdout (e.g. StringIO) and non-pipe fds are never treated as closed pipes.
        with mock.patch("dasteam.msg.service.sys.stdout", io.StringIO()):
            self.assertFalse(_stdout_pipe_closed())
        with tempfile.TemporaryFile() as f:
            self.assertFalse(pipe_read_end_closed(f.fileno()))
        with open(os.devnull, "w") as f:
            self.assertFalse(pipe_read_end_closed(f.fileno()))

        # Duplicated read ends: stays open until the last reader closes.
        r_fd, w_fd = os.pipe()
        r2_fd = os.dup(r_fd)
        try:
            self.assertFalse(pipe_read_end_closed(w_fd))
            os.close(r_fd)
            r_fd = -1
            self.assertFalse(pipe_read_end_closed(w_fd))
            os.close(r2_fd)
            r2_fd = -1
            self.assertTrue(pipe_read_end_closed(w_fd))
        finally:
            for fd in (r_fd, r2_fd, w_fd):
                if fd >= 0:
                    os.close(fd)

        # Full pipe buffer with an open reader must still report False, then True once closed.
        r_fd, w_fd = os.pipe()
        try:
            os.set_blocking(w_fd, False)
            while True:
                try:
                    os.write(w_fd, b"x" * 4096)
                except BlockingIOError:
                    break
            self.assertFalse(pipe_read_end_closed(w_fd))
            os.close(r_fd)
            r_fd = -1
            self.assertTrue(pipe_read_end_closed(w_fd))
        finally:
            for fd in (r_fd, w_fd):
                if fd >= 0:
                    os.close(fd)

        # Closed fd returns False without raising.
        r_fd, w_fd = os.pipe()
        os.close(r_fd)
        os.close(w_fd)
        self.assertFalse(pipe_read_end_closed(w_fd))

        # kqueue fallback (macOS/BSD) when select.poll is unavailable.
        if hasattr(select, "kqueue"):
            kq_only = SimpleNamespace(
                kqueue=select.kqueue,
                kevent=select.kevent,
                KQ_FILTER_WRITE=select.KQ_FILTER_WRITE,
                KQ_EV_ADD=select.KQ_EV_ADD,
                KQ_EV_ONESHOT=select.KQ_EV_ONESHOT,
                KQ_EV_EOF=select.KQ_EV_EOF,
                KQ_EV_ERROR=select.KQ_EV_ERROR,
            )
            r_fd, w_fd = os.pipe()
            try:
                with mock.patch.object(platform_process, "select", kq_only):
                    self.assertFalse(pipe_read_end_closed(w_fd))
                    os.close(r_fd)
                    r_fd = -1
                    self.assertTrue(pipe_read_end_closed(w_fd))
            finally:
                for fd in (r_fd, w_fd):
                    if fd >= 0:
                        os.close(fd)

if __name__ == "__main__":
    unittest.main()
