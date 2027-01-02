# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Step 8: offers, computed free slots, sub-agent guard, role coordinator/coord (v61)."""

from __future__ import annotations

import contextlib
import http.client
import io
import json
import os
import sqlite3
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.adapters.subagent_guard import launch_refusal
from dasteam.compaction import build_restore_block
from dasteam.config import DEFAULT_RESTORE_PARTS, load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.levels import LevelTable
from dasteam.managed.bridge import Bridge
from dasteam.managed.team import NOT_RECORDED, PLACEHOLDERS, Managed
from dasteam.msg.cli import _require_wait_flags, build_parser as build_msg_parser, run_cli
from dasteam.msg.service import capacity_text
from dasteam.offers import (
    check_offer_launch,
    computed_free_from_offers,
    find_offer_key,
    format_offers,
    load_offers,
    offers_json,
    parse_offers,
)
from dasteam.store.db import LocalStore, SCHEMA_VERSION
from dasteam.tui.web import Dashboard, make_handler as make_web_handler
from dasteam.util import VALID_ROLES, UsageError, normalize_role


class TestOffersHelpers(unittest.TestCase):
    def test_parse_and_format_offers(self) -> None:
        parsed = parse_offers("Opus=2, sonnet=3, opus=1")
        self.assertEqual(parsed, {"opus": 3, "sonnet": 3})
        self.assertEqual(format_offers(parsed), "opus=3, sonnet=3")
        self.assertEqual(parse_offers("0"), {})
        self.assertEqual(parse_offers("none"), {})
        self.assertEqual(format_offers({}), "none")
        self.assertEqual(format_offers(None), "")
        self.assertEqual(load_offers(offers_json(parsed)), parsed)
        self.assertIsNone(offers_json(None))
        self.assertIsNone(load_offers(None))
        with self.assertRaises(UsageError):
            parse_offers("opus=abc")
        with self.assertRaises(UsageError):
            parse_offers("bad-entry")

    def test_find_offer_key_longest_wins(self) -> None:
        offers = {"opus": 2, "opus-5": 1}
        self.assertEqual(find_offer_key(offers, "claude-opus-5-5"), "opus-5")
        self.assertEqual(find_offer_key(offers, "claude-opus-4"), "opus")
        self.assertIsNone(find_offer_key(offers, "claude-haiku-4"))

    def test_computed_free_from_offers(self) -> None:
        table = LevelTable.from_config({"L6": ["opus"], "L4": ["sonnet"]})
        offers = {"opus": 2, "sonnet": 3}
        self.assertEqual(computed_free_from_offers(table, offers, []), {6: 2, 4: 3})
        self.assertEqual(
            computed_free_from_offers(table, offers, ["claude-opus-5-5", "sonnet"]),
            {6: 1, 4: 2},
        )
        # Over-subscribed model clamps at 0 and drops zero level.
        self.assertEqual(
            computed_free_from_offers(table, offers, ["opus", "opus", "opus"]),
            {4: 3},
        )

    def test_check_offer_launch(self) -> None:
        self.assertIsNone(check_offer_launch(None, None, []))
        self.assertIn("no sub-agents", check_offer_launch({}, "opus", []) or "")
        self.assertIn("must specify a model", check_offer_launch({"opus": 1}, None, []) or "")
        self.assertIn("not offered", check_offer_launch({"opus": 1}, "sonnet", []) or "")
        self.assertIn("offered limit (1/1", check_offer_launch({"opus": 1}, "claude-opus-5", ["opus"]) or "")
        self.assertIsNone(check_offer_launch({"opus": 2}, "claude-opus-5", ["opus"]))
        # A running sub-agent with no recorded model must not slip past the allowance (#12704).
        self.assertIsNotNone(check_offer_launch({"opus": 1}, "opus", [None]))
        self.assertIsNotNone(check_offer_launch({"opus": 1}, "opus", [""]))
        self.assertIsNotNone(check_offer_launch({"opus": 1, "sonnet": 1}, "opus", [None]))
        self.assertIsNone(check_offer_launch({"opus": 2, "sonnet": 1}, "opus", [None]))

    def test_computed_free_with_default_level_table(self) -> None:
        table = LevelTable.from_config(None)
        self.assertEqual(table.level_of("opus"), 6)
        self.assertEqual(table.level_of("sonnet"), 4)
        self.assertEqual(
            computed_free_from_offers(table, {"opus": 2, "sonnet": 3}, ["opus"]),
            {6: 1, 4: 3},
        )


class TestOffersStoreAndMigration(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.config = load_config(home=self.home)
        self.store = LocalStore(self.config)
        self.store.create_topic("team")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_schema_version_and_rpc_methods(self) -> None:
        self.assertGreaterEqual(SCHEMA_VERSION, 61)
        self.assertIn("set_managed_member_offers", ALLOWED_RPC_METHODS)
        self.assertIn("member_offers", ALLOWED_RPC_METHODS)
        self.assertEqual(self.store.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)

    def test_migration_idempotent_from_59_and_60(self) -> None:
        for start_ver in (59, 60):
            sub_dir = self.home / f"mig_{start_ver}"
            sub_dir.mkdir()
            cfg = load_config(home=sub_dir)
            st0 = LocalStore(cfg)
            st0.close()
            db_path = sub_dir / "state.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("DROP TABLE managed_members")
            conn.execute(
                """
                CREATE TABLE managed_members (
                    topic       TEXT NOT NULL REFERENCES topics(name),
                    name        TEXT NOT NULL COLLATE NOCASE,
                    cli         TEXT NOT NULL,
                    role        TEXT NOT NULL,
                    cwd         TEXT NOT NULL,
                    model       TEXT,
                    args        TEXT NOT NULL DEFAULT '[]',
                    prompt      TEXT,
                    created_at  REAL NOT NULL,
                    proxy       TEXT,
                    host        TEXT,
                    start_token TEXT,
                    PRIMARY KEY (topic, name)
                )
                """
            )
            conn.execute(f"PRAGMA user_version = {start_ver}")
            conn.commit()
            conn.close()

            st = LocalStore(cfg)
            try:
                cols = {r["name"] for r in st.query_sql("PRAGMA table_info(managed_members)")}
                self.assertTrue({"offers", "offers_updated_at", "offers_history"}.issubset(cols))
                self.assertEqual(st.query_sql("PRAGMA user_version")[0]["user_version"], SCHEMA_VERSION)
            finally:
                st.close()

    def test_offers_crud_and_history(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        m = self.store.add_managed_member(
            topic="team", name="Coord", cli="claude", role="coord", cwd=str(self.home),
            offers={"opus": 2, "sonnet": 3},
        )
        self.assertEqual(m["role"], "coordinator")
        self.assertEqual(m["offers"], {"opus": 2, "sonnet": 3})
        self.assertIsNotNone(m["offers_updated_at"])
        self.assertEqual(len(m["offers_history"]), 1)

        updated = self.store.set_managed_member_offers(
            topic="team", name="coord", offers={"opus": 1, "sonnet": 4}, by="Manager",
        )
        self.assertEqual(updated["offers"], {"opus": 1, "sonnet": 4})
        self.assertEqual(len(updated["offers_history"]), 2)
        self.assertEqual(updated["offers_history"][-1]["by"], "Manager")

        info = self.store.member_offers(agent="Coord", topic="team")
        self.assertIsNotNone(info)
        self.assertEqual(info["offers"], {"opus": 1, "sonnet": 4})

    def test_managed_set_offers_mails_once_and_template(self) -> None:
        mg = Managed(self.store, self.config)
        self.store.create_managed_team(
            host=mg.host, topic="team", socket="sock", bridge_token="tok",
            prompt_template="Hello {name} ({role}) offers={offers}",
        )
        self.assertIn("offers", PLACEHOLDERS)
        mg.topic = "team"
        team = self.store.managed_team(topic="team")

        m_unset = self.store.add_managed_member(
            topic="team", name="Old", cli="claude", role="member", cwd=str(self.home),
        )
        self.assertIsNone(m_unset["offers"])
        self.assertEqual(mg.prompt_values(team, m_unset)["offers"], NOT_RECORDED)

        m = self.store.add_managed_member(
            topic="team", name="Atlas", cli="claude", role="coordinator", cwd=str(self.home),
            offers={"opus": 2, "sonnet": 3},
        )
        self.assertEqual(mg.render_prompt(team["prompt_template"], team, m), "Hello Atlas (coordinator) offers=opus=2, sonnet=3")

        res = mg.set_offers("Atlas", {"opus": 2, "sonnet": 4}, actor="Manager")
        self.assertEqual(res["offers"], {"opus": 2, "sonnet": 4})
        mid = res["notified_message_id"]
        self.assertIsInstance(mid, int)
        msgs = self.store.recent_messages(topics=["team"], limit=10)
        self.assertEqual(len(msgs), 1)
        self.assertIn("opus=2, sonnet=4", msgs[0]["body"])
        self.assertIn("replace any in your creation message", msgs[0]["body"])

    def test_who_computed_free_slots_and_manual_fallback(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Coord", cli="claude", role="coordinator", cwd=str(self.home),
            offers={"opus": 2, "sonnet": 1},
        )
        self.store.join_session(session_id="s-coord", agent="Coord", topics=["team"], cli="claude", role="coord")
        self.store.join_session(
            session_id="s-sub1", agent="Coord.w1", topics=["team"], cli="claude", model="claude-opus-5-5",
        )
        self.store.join_session(session_id="s-legacy", agent="Legacy", topics=["team"], cli="claude", role="member")
        self.store.declare_free(agent="Legacy", free={6: 5}, session_id="s-legacy")

        rows = {r["agent"]: r for r in self.store.who(topic="team")}
        self.assertEqual(rows["Coord"]["role"], "coordinator")
        self.assertTrue(rows["Coord"]["free_computed"])
        self.assertEqual(rows["Coord"]["free_levels"], {6: 1, 4: 1})
        self.assertEqual(rows["Coord"]["free"], 2)
        # Legacy member without offers retains manual declaration.
        self.assertFalse(rows["Legacy"]["free_computed"])
        self.assertEqual(rows["Legacy"]["free_levels"], {6: 5})
        self.assertEqual(capacity_text({"free_levels": {}, "free_computed": True}), "free 0")

    def test_standby_holds_across_wait_rearm_with_offers(self) -> None:
        from dasteam.daemon.monitor import TeamMonitor

        self.config.monitor["disk_alert_gib"] = 0
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Saturn", cli="claude", role="member", cwd=str(self.home),
            offers={"opus": 1},
        )
        self.store.join_session(session_id="s-mars", agent="Mars", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-sat", agent="Saturn", topics=["team"], cli="claude", role="member")
        # Member declared --free 0 while offers still compute L6=1.
        self.store.declare_free(agent="Saturn", free=0, session_id="s-sat")
        mon = TeamMonitor(self.store, self.config, manager="Mars", topic="team", mem_alert_gib=0.0,
                          listener_grace_s=1e9)
        mon.check_once()
        self.assertEqual(
            [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"],
            ["member_capacity:saturn:L6=1"],
        )

        # Manager puts Saturn on standby: effective capacity is L6=1, not declared 0.
        res = self.store.set_standby(agent="Saturn", by="Mars")
        self.assertEqual(res["free"], "L6=1")
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # Re-arming `msg wait --free L6=1` keeps standby and fires no repeat alert.
        rearm = self.store.declare_free(agent="Saturn", free={6: 1}, session_id="s-sat")
        self.assertTrue(rearm["standby"])
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # Declaring --free 0 while offers still compute L6=1 also keeps standby.
        zero = self.store.declare_free(agent="Saturn", free=0, session_id="s-sat")
        self.assertTrue(zero["standby"])
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # Increasing offers above standby_free clears standby and alerts on the new capacity.
        self.store.set_managed_member_offers(topic="team", name="Saturn", offers={"opus": 2}, by="Mars")
        mon.check_once()
        self.assertEqual(
            [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"],
            ["member_capacity:saturn:L6=2"],
        )
        after = self.store.declare_free(agent="Saturn", free={6: 2}, session_id="s-sat")
        self.assertFalse(after["standby"])

    def test_standby_holds_when_subagent_joins_with_offers(self) -> None:
        from dasteam.daemon.monitor import TeamMonitor

        self.config.monitor["disk_alert_gib"] = 0
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Wieland", cli="codex", role="developer", cwd=str(self.home),
            offers={"opus": 2},
        )
        self.store.join_session(session_id="s-freya", agent="Freya", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-w", agent="Wieland", topics=["team"], cli="codex", role="developer")
        # Manual declaration is 1 while offers compute L6=2 (exact shape of alert #17544).
        self.store.declare_free(agent="Wieland", free={6: 1}, session_id="s-w")
        mon = TeamMonitor(self.store, self.config, manager="Freya", topic="team", mem_alert_gib=0.0,
                          listener_grace_s=1e9)
        mon.check_once()
        self.assertEqual(
            [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"],
            ["member_capacity:wieland:L6=2"],
        )

        # Manager puts Wieland on standby at offers-computed L6=2.
        res = self.store.set_standby(agent="Wieland", by="Freya")
        self.assertEqual(res["free"], "L6=2")
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # A sub-agent joins: manual free drops 1 -> 0, but offers still compute L6=1 <= standby_free=2.
        self.store.join_session(
            session_id="s-sub1", agent="Wieland.sub1", topics=["team"], cli="codex", model="claude-opus-5",
        )
        rows = {r["agent"]: r for r in self.store.who(topic="team")}
        self.assertEqual(rows["Wieland"]["free_levels"], {6: 1})
        self.assertTrue(rows["Wieland"]["standby"])
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

    def test_standby_covers_offers_total_and_holds_when_subagents_retire(self) -> None:
        from dasteam.daemon.monitor import TeamMonitor

        self.config.monitor["disk_alert_gib"] = 0
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Wieland", cli="codex", role="developer", cwd=str(self.home),
            offers={"opus": 2},
        )
        self.store.join_session(session_id="s-freya", agent="Freya", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-w", agent="Wieland", topics=["team"], cli="codex", role="developer")
        # Both offered slots are busy (computed free = 0) when standby is given.
        self.store.join_session(
            session_id="s-sub1", agent="Wieland.sub1", topics=["team"], cli="codex", model="claude-opus-5",
        )
        self.store.join_session(
            session_id="s-sub2", agent="Wieland.sub2", topics=["team"], cli="codex", model="claude-opus-5",
        )
        self.store.set_standby(agent="Wieland", by="Freya")
        sess = self.store.get_session(session_id="s-w")
        self.assertEqual(sess["standby_free"], 2)

        # Re-arming at 0 while busy keeps standby.
        rearm = self.store.declare_free(agent="Wieland", free=0, session_id="s-w")
        self.assertTrue(rearm["standby"])

        # Both sub-agents retire: free returns to 2 == standby_free=2, so standby holds with no alert.
        self.store.leave_session(session_id="s-sub1")
        self.store.leave_session(session_id="s-sub2")
        mon = TeamMonitor(self.store, self.config, manager="Freya", topic="team", mem_alert_gib=0.0,
                          listener_grace_s=1e9)
        mon.check_once()
        rows = {r["agent"]: r for r in self.store.who(topic="team")}
        self.assertTrue(rows["Wieland"]["standby"])
        self.assertEqual(rows["Wieland"]["free_levels"], {6: 2})
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

    def test_standby_survives_assignment_and_ends_on_task_close(self) -> None:
        from dasteam.daemon.monitor import TeamMonitor

        self.config.monitor["disk_alert_gib"] = 0
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Saturn", cli="claude", role="member", cwd=str(self.home),
            offers={"opus": 1},
        )
        self.store.join_session(session_id="s-mars", agent="Mars", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-sat", agent="Saturn", topics=["team"], cli="claude", role="member")
        self.store.join_session(
            session_id="s-sub", agent="Saturn.w1", topics=["team"], cli="claude", model="claude-opus-5",
        )
        mon = TeamMonitor(self.store, self.config, manager="Mars", topic="team", mem_alert_gib=0.0,
                          listener_grace_s=1e9)

        # Standby holds across task assignment to Saturn.
        self.store.set_standby(agent="Saturn", by="Mars")
        t1 = self.store.add_task(topic="team", title="own task", owner="Saturn", assigner="Mars")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])
        mon.check_once()
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # Closing Saturn's task (done) ends standby.
        self.store.update_task(task_id=t1["id"], state="done", actor="Saturn")
        self.assertIsNone(self.store.get_session(session_id="s-sat")["standby_at"])

        # Closing Saturn's task (cancelled) also ends standby.
        self.store.set_standby(agent="Saturn", by="Mars")
        t2 = self.store.add_task(topic="team", title="cancel me", owner="Saturn", assigner="Mars")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])
        self.store.update_task(task_id=t2["id"], state="cancelled", actor="Mars")
        self.assertIsNone(self.store.get_session(session_id="s-sat")["standby_at"])

        # Closing a sub-agent's task (done, cancelled, or PR merge) never ends the parent's standby.
        self.store.set_standby(agent="Saturn", by="Mars")
        t3 = self.store.add_task(
            topic="team", title="sub task", owner="Saturn.w1", assigner="Saturn",
            brief={"goal": "g", "done": "d", "cap": "30m"},
        )
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])
        self.store.update_task(task_id=t3["id"], state="done", actor="Saturn.w1")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])

        t4 = self.store.add_task(
            topic="team", title="sub cancel", owner="Saturn.w1", assigner="Saturn",
            brief={"goal": "g", "done": "d", "cap": "30m"},
        )
        self.store.update_task(task_id=t4["id"], state="cancelled", actor="Saturn")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])

        self.store.add_task(
            topic="team", title="sub pr task", owner="Saturn.w1", assigner="Saturn",
            pr="https://github.com/org/repo/pull/2",
            brief={"goal": "g", "done": "d", "cap": "30m"},
        )
        self.store.close_tasks_for_pr(pr="https://github.com/org/repo/pull/2", actor="bot", note="merged")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])

        # Sub-agent join and retire also keep the parent's standby.
        self.store.join_session(
            session_id="s-sub2", agent="Saturn.w2", topics=["team"], cli="claude", model="claude-opus-5",
        )
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])
        self.store.leave_session(session_id="s-sub2")
        self.assertIsNotNone(self.store.get_session(session_id="s-sat")["standby_at"])

        # Closing a PR-linked task owned by the member itself ends standby and alerts again.
        self.store.leave_session(session_id="s-sub")
        self.store.set_standby(agent="Saturn", by="Mars")
        self.store.add_task(
            topic="team", title="pr task", owner="Saturn", assigner="Mars",
            pr="https://github.com/org/repo/pull/1",
        )
        self.store.close_tasks_for_pr(pr="https://github.com/org/repo/pull/1", actor="bot", note="merged")
        self.assertIsNone(self.store.get_session(session_id="s-sat")["standby_at"])
        mon.check_once()
        self.assertEqual(
            [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"],
            ["member_capacity:saturn:L6=1"],
        )

    def test_create_alert_suppresses_member_capacity_when_standby_wins_race(self) -> None:
        self.config.monitor["disk_alert_gib"] = 0
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Tyr", cli="codex", role="member", cwd=str(self.home),
            offers={"opus": 2},
        )
        self.store.join_session(session_id="s-freya", agent="Freya", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-tyr", agent="Tyr", topics=["team"], cli="codex", role="member")
        self.store.set_standby(agent="Tyr", by="Freya")

        # Stale monitor pass calling create_alert after set_standby must be suppressed (no row, no mail).
        res = self.store.create_alert(
            kind="member_capacity",
            dedup_key="member_capacity:tyr:L6=2",
            detail="Tyr has free slots L6=2",
            topic="team",
            agent="tyr",
            teams=["team"],
            fallback_manager="Freya",
            fallback_topic="team",
        )
        self.assertTrue(res.get("suppressed"))
        self.assertTrue(res.get("deduplicated"))
        self.assertEqual([a for a in self.store.list_alerts() if a["kind"] == "member_capacity"], [])

        # Raising offers above standby_free ends standby protection so the alert fires.
        self.store.set_managed_member_offers(topic="team", name="Tyr", offers={"opus": 3}, by="owner")
        res2 = self.store.create_alert(
            kind="member_capacity",
            dedup_key="member_capacity:tyr:L6=3",
            detail="Tyr has free slots L6=3",
            topic="team",
            agent="tyr",
            teams=["team"],
            fallback_manager="Freya",
            fallback_topic="team",
        )
        self.assertFalse(res2.get("suppressed", False))
        self.assertEqual(
            [a["dedup_key"] for a in self.store.list_alerts() if a["kind"] == "member_capacity"],
            ["member_capacity:tyr:L6=3"],
        )

    def test_standby_kept_across_join_of_same_member(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Saturn", cli="claude", role="member", cwd=str(self.home),
            offers={"opus": 2},
        )
        self.store.join_session(session_id="s-mars", agent="Mars", topics=["team"], cli="claude", role="manager")
        self.store.join_session(session_id="s-sat-1", agent="Saturn", topics=["team"], cli="claude", role="member")
        sb = self.store.set_standby(agent="Saturn", by="Mars")

        # Re-join with a new session_id (replacing active session) keeps standby.
        self.store.join_session(session_id="s-sat-2", agent="Saturn", topics=["team"], cli="claude", role="member")
        s2 = self.store.get_session(session_id="s-sat-2")
        self.assertEqual(s2["standby_at"], sb["standby_at"])
        self.assertEqual(s2["standby_by"], "Mars")
        self.assertEqual(s2["standby_free"], 2)

        # Plain leave (state='retired') then re-join with a new session_id keeps standby.
        self.store.leave_session(session_id="s-sat-2")
        self.store.join_session(session_id="s-sat-3", agent="Saturn", topics=["team"], cli="claude", role="member")
        s3 = self.store.get_session(session_id="s-sat-3")
        self.assertEqual(s3["standby_at"], sb["standby_at"])
        self.assertEqual(s3["standby_by"], "Mars")
        self.assertEqual(s3["standby_free"], 2)

        # Full retire (state='done') does NOT carry standby into a future join.
        self.store.leave_session(session_id="s-sat-3", done_status="retired")
        self.store.join_session(session_id="s-sat-4", agent="Saturn", topics=["team"], cli="claude", role="member")
        s4 = self.store.get_session(session_id="s-sat-4")
        self.assertIsNone(s4["standby_at"])
        self.assertIsNone(s4["standby_by"])
        self.assertIsNone(s4["standby_free"])

    def test_subagent_guard_enforces_offers(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Coord", cli="claude", role="coordinator", cwd=str(self.home),
            offers={"opus": 1, "sonnet": 2},
        )
        self.store.join_session(session_id="s-coord", agent="Coord", topics=["team"], cli="claude", role="coordinator")
        t = self.store.add_task(
            topic="team", assigner="Coord", owner="Coord.w1", title="work",
            brief={"goal": "do thing", "done": "tests pass", "cap": "30m"},
        )
        brief = f"You are Coord.w1. Run `msg brief {t['id']}` and follow it."

        self.assertIn("must specify a model", launch_refusal(self.store, "Coord", {"prompt": brief}) or "")
        self.assertIn("not offered", launch_refusal(self.store, "Coord", {"prompt": brief, "model": "haiku"}) or "")
        self.assertIsNone(launch_refusal(self.store, "Coord", {"prompt": brief, "model": "claude-opus-5"}))

        self.store.join_session(
            session_id="s-sub1", agent="Coord.w1", topics=["team"], cli="claude", model="claude-opus-5",
        )
        self.assertIn(
            "offered limit (1/1",
            launch_refusal(self.store, "Coord", {"prompt": brief, "model": "opus"}) or "",
        )
        # Codex task_name path also enforces offers.
        self.assertIn(
            "offered limit (1/1",
            launch_refusal(self.store, "Coord", {"task_name": "w1", "model": "opus"}) or "",
        )
        self.assertIsNone(launch_refusal(self.store, "Coord", {"prompt": brief, "model": "sonnet"}))

    def test_role_normalization_and_wait_flags(self) -> None:
        self.assertIn("coordinator", VALID_ROLES)
        self.assertEqual(normalize_role("coord"), "coordinator")
        self.assertEqual(normalize_role("COORD"), "coordinator")
        p = build_msg_parser()
        ns = p.parse_args(["join", "--role", "coord", "--topic", "team"])
        self.assertEqual(ns.role, "coordinator")

        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(
            topic="team", name="Coord", cli="claude", role="coord", cwd=str(self.home),
            offers={"opus": 1},
        )
        sess_coord = self.store.join_session(
            session_id="s-c", agent="Coord", topics=["team"], cli="claude", role="coord",
        )
        # With recorded offers, --free is NOT required.
        _require_wait_flags(sess_coord, status="waiting", free=None, store=self.store)

        sess_manual = self.store.join_session(
            session_id="s-m", agent="Manual", topics=["team"], cli="claude", role="member",
        )
        # Without recorded offers, --free IS still required.
        with self.assertRaises(UsageError):
            _require_wait_flags(sess_manual, status="waiting", free=None, store=self.store)

    def test_compaction_section_3_offers(self) -> None:
        self.assertIn("offers", DEFAULT_RESTORE_PARTS)
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")

        # Member with no recorded offers.
        self.store.add_managed_member(topic="team", name="Old", cli="claude", role="member", cwd=str(self.home))
        self.store.join_session(session_id="s-old", agent="Old", topics=["team"], cli="claude")
        block_old = build_restore_block(self.store, self.config, session_id="s-old", cli="claude")
        self.assertIn("Sub-agent allowance: none recorded.", block_old)
        self.assertIn("creation message's numbers stand", block_old)

        # Member with recorded offers.
        self.store.add_managed_member(
            topic="team", name="Coord", cli="claude", role="coordinator", cwd=str(self.home),
            offers={"opus": 2, "sonnet": 3},
        )
        self.store.join_session(session_id="s-coord", agent="Coord", topics=["team"], cli="claude", role="coordinator")
        with mock.patch("dasteam.compaction.DEFAULT_INSTRUCTIONS_TEXT", "test instructions"):
            block_new = build_restore_block(self.store, self.config, session_id="s-coord", cli="claude")
        self.assertIn("Sub-agent allowance (last changed ", block_new)
        self.assertIn(": opus=2, sonnet=3", block_new)
        self.assertIn("These numbers replace any in your creation message.", block_new)

    def test_compaction_finds_the_managed_team_among_several_topics(self) -> None:
        self.store.create_topic("aside")
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team", name="Two", cli="claude", role="member", cwd=str(self.home),
                                      offers={"opus": 1})
        self.store.join_session(session_id="s-two", agent="Two", topics=["aside", "team"], cli="claude")
        self.assertIn(": opus=1", build_restore_block(self.store, self.config, session_id="s-two", cli="claude"))

    # -- `msg offers` --

    def msg(self, *argv: str) -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        env = {"DASTEAM_HOME": str(self.home), "DASTEAM_ALLOW_UNSAFE_FS": "1", "DASTEAM_URL": ""}
        with mock.patch.dict(os.environ, env), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                code = run_cli(["offers", *argv])
            except SystemExit as e:
                code = int(e.code or 0)
        return code, out.getvalue(), err.getvalue()

    def test_msg_offers_queries_and_records_the_callers_own(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team", name="Atlas", cli="claude", role="developer", cwd=str(self.home))
        self.store.join_session(session_id="s-a", agent="Atlas", topics=["team"], cli="claude")
        self.store.join_session(session_id="s-w", agent="Atlas.w", topics=["team"], cli="claude", model="claude-opus-5-5")
        self.store.join_session(session_id="s-b", agent="Loner", topics=["team"], cli="claude")

        code, out, _ = self.msg("--as", "Atlas")
        self.assertEqual((code, len(out.splitlines())), (0, 1))
        self.assertIn("not recorded", out)
        code, out, _ = self.msg("--as", "Atlas", "opus=2,", "sonnet=4")  # written with a space
        self.assertEqual((code, len(out.splitlines())), (0, 1))
        self.assertTrue(out.startswith("Atlas: sub-agent allowance opus=2 (1 running), sonnet=4 (0 running); set by itself 20"), out)
        self.assertEqual(self.store.member_offers(agent="Atlas")["offers"], {"opus": 2, "sonnet": 4})
        self.assertEqual(self.store.managed_member(topic="team", name="Atlas")["offers_history"][-1]["by"], "Atlas")
        self.assertEqual(self.store.recent_messages(topics=["team"], limit=10), [])  # no mail to itself

        # A sub-agent reads its parent's and records nothing.
        self.assertEqual(self.msg("--as", "Atlas.w")[1], out)
        code, _, err = self.msg("--as", "Atlas.w", "opus=9")
        self.assertEqual((code, len(err.splitlines())), (64, 1))
        for bad in ("opus", "opus=x", "", "a b=1"):
            code, _, err = self.msg("--as", "Atlas", bad)
            self.assertEqual((code, len(err.splitlines())), (64, 1), bad)
        self.assertEqual(self.store.member_offers(agent="Atlas")["offers"], {"opus": 2, "sonnet": 4})

        out = self.msg("--as", "Atlas", "0")[1]
        self.assertTrue(out.startswith("Atlas: sub-agent allowance no sub-agents; 1 running outside it; set by itself 20"), out)
        self.assertEqual(self.store.member_offers(agent="Atlas")["offers"], {})
        self.assertEqual(self.msg("--as", "Loner")[0], 64)

    def test_who_set_the_allowance_is_shown(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team", name="Atlas", cli="claude", role="developer", cwd=str(self.home),
                                      offers={"opus": 1})
        self.store.join_session(session_id="s-a", agent="Atlas", topics=["team"], cli="claude")
        by = lambda: ({r["agent"]: r for r in self.store.who(topic="team")}["Atlas"]["offers_by"],
                      self.store.member_offers(agent="Atlas")["offers_by"])
        self.assertEqual(by(), (None, None))
        self.assertIn("; set when added 20", self.msg("--as", "Atlas")[1])
        self.msg("--as", "Atlas", "opus=5")
        self.assertEqual(by(), ("Atlas", "Atlas"))
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        mg.set_offers("Atlas", {"opus": 2})
        self.assertEqual(by(), ("owner", "owner"))
        self.assertIn("; set by owner 20", self.msg("--as", "Atlas")[1])

    # -- the prompts of a start --

    def prompt_of(self, mg: Managed, **how: bool) -> str:
        """The prompt `run` gives the member's CLI."""
        with mock.patch("os.chdir"), mock.patch("os.execvpe") as execvpe, contextlib.redirect_stdout(io.StringIO()):
            mg.run("team", "Atlas", **how)
        return execvpe.call_args.args[1][-1]

    def test_every_start_prompt_ends_with_the_recorded_allowance(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team", name="Atlas", cli="claude", role="developer", cwd=str(self.home),
                                      prompt="Do the work.")
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        starts: list[dict[str, bool]] = [{"fresh": True}, {"reset": True}, {}]
        self.store.join_session(session_id="s-a", agent="Atlas", topics=["team"], cli="claude")
        self.assertEqual(self.prompt_of(mg, fresh=True), "Do the work.")
        for how in starts:
            self.assertNotIn("allowance", self.prompt_of(mg, **how))
        self.store.set_managed_member_offers(topic="team", name="Atlas", offers={"astra": 2, "sol": 4})
        for how in starts:
            self.assertEqual(self.prompt_of(mg, **how).splitlines()[-1],
                             "Sub-agent allowance: astra=2, sol=4 (query: `msg offers`).")
        self.assertIn("restarted", self.prompt_of(mg))
        self.store.set_managed_member_offers(topic="team", name="Atlas", offers={})
        self.assertEqual(self.prompt_of(mg).splitlines()[-1], "Sub-agent allowance: no sub-agents (query: `msg offers`).")

    # -- the button on a member's row --

    def test_dashboard_sets_the_allowance_of_a_member_on_another_host(self) -> None:
        (self.home / "config.toml").write_text('[web]\nas = "Boss"\n', encoding="utf-8")
        self.store.create_managed_team(host="elsewhere", topic="team", socket="sock", bridge_token="tok")
        self.store.add_managed_member(topic="team", name="Atlas", cli="claude", role="developer", cwd=str(self.home))
        dash = Dashboard(self.store, load_config(home=self.home, allow_unsafe_fs=True))
        self.addCleanup(dash.close)
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_web_handler(dash, {"127.0.0.1"}))
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        threading.Thread(target=server.serve_forever, daemon=True).start()

        def post(name: str, body: object, token: str = dash.token) -> tuple[int, dict]:
            conn = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=10)
            try:
                conn.request("POST", f"/term/team/{name}/offers", json.dumps(body),
                             {"Content-Type": "application/json", "X-Dasteam-Token": token})
                res = conn.getresponse()
                return res.status, json.loads(res.read())
            finally:
                conn.close()

        code, res = post("Atlas", {"offers": {"astra": 2, "Sol": 4}})
        self.assertEqual((code, res["offers"], res["offers_by"]), (200, {"astra": 2, "sol": 4}, "Boss"))
        msgs = self.store.recent_messages(topics=["team"], limit=10)
        self.assertEqual(len(msgs), 1)
        self.assertIn("astra=2, sol=4", msgs[0]["body"])
        for body in ({}, {"offers": None}, {"offers": "0"}, {"offers": {"opus": ""}}):
            self.assertEqual(post("Atlas", body)[0], 400, body)
        self.assertEqual(post("Atlas", {"offers": {}}, token="wrong")[0], 403)
        self.assertEqual(post("Nobody", {"offers": {}})[0], 404)
        self.assertEqual(self.store.member_offers(agent="Atlas")["offers"], {"astra": 2, "sol": 4})
        self.assertEqual(post("Atlas", {"offers": {}})[0], 200)
        self.assertEqual(self.store.member_offers(agent="Atlas")["offers"], {})

    # -- the Add member request --

    def test_bridge_add_passes_the_allowance_and_refuses_a_bad_one(self) -> None:
        self.store.create_managed_team(host="local", topic="team", socket="sock", bridge_token="tok")
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        bridge = Bridge(self.store, self.config, managed=mg)
        req = {"name": "Atlas", "cli": "claude", "role": "developer", "cwd": str(self.home)}
        with mock.patch.object(mg, "add", return_value={}) as add:
            bridge.add({**req, "offers": {"Astra": 2, "sol": 4}})
            self.assertEqual(add.call_args.kwargs["offers"], {"astra": 2, "sol": 4})
            bridge.add(req)
            self.assertIsNone(add.call_args.kwargs["offers"])
            add.reset_mock()
            for bad in ({"opus": ""}, {"opus": -1}, {"two words": 1}, ["opus"]):
                with self.assertRaises(UsageError):
                    bridge.add({**req, "offers": bad})
            add.assert_not_called()


class TestLiveSubagents(unittest.TestCase):
    def test_a_silent_sub_agent_stops_counting(self) -> None:
        from dasteam.offers import LIVE_SUBAGENT_S, running_models
        rows = [{"model": "opus", "heartbeat_at": 10_000.0}, {"model": "old", "heartbeat_at": 10_000.0 - LIVE_SUBAGENT_S - 1},
                {"model": "older-store"}]
        self.assertEqual(running_models(rows, 10_000.0), ["opus", "older-store"])

    def test_an_agy_alias_is_checked_by_number_only(self) -> None:
        from dasteam.offers import check_alias_launch
        self.assertIsNone(check_alias_launch({"neon": 1}, 0))
        self.assertIn("1/1", check_alias_launch({"neon": 1}, 1))
        self.assertIsNotNone(check_alias_launch({}, 0))


if __name__ == "__main__":
    unittest.main()
