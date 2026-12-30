# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Task #10469 Track B: framed block, creation message, mission/rules (v60), #132906 follow-ups."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import time
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.compaction_hook import (
    CODEX_MAX_RESTORE_CHARS,
    evaluate_compact,
    run_compaction_hook_cli,
)
from dasteam.compaction import (
    COMPACTION_FOOTER_LINE,
    COMPACTION_FRAME_END,
    COMPACTION_FRAME_START,
    COMPACTION_PREFACE,
    COMPACT_HOOK_TIMEOUT_S,
    HOOK_STORE_TIMEOUT_S,
    build_restore_block,
)
from dasteam.config import DEFAULT_RESTORE_MAX_CHARS, DEFAULT_RESTORE_PARTS, load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.msg.cli import SHELL_RULE
from dasteam.msg.cli import run_cli as run_msg_cli
from dasteam.store.db import SCHEMA_VERSION, LocalStore
from dasteam.store.team_docs import TEAM_RULES_INLINE_LIMIT


class TestCompactionFrameAndMissionRules(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.home = Path(self._tmp.name)
        self.config = load_config(home=self.home)
        self.store = LocalStore(self.config)
        self.store.create_topic(name="dasteam", description="team")

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _join(self, agent: str = "Alice", sid: str = "sess-alice", role: str = "developer", cli: str = "claude") -> None:
        self.store.join_session(
            session_id=sid,
            agent=agent,
            topics=["dasteam"],
            cli=cli,
            host="devbox",
            role=role,
            status="working on B",
        )

    def test_defaults_and_listener_alias(self) -> None:
        self.assertGreaterEqual(SCHEMA_VERSION, 60)
        self.assertEqual(DEFAULT_RESTORE_MAX_CHARS, 12000)
        self.assertEqual(self.config.compaction.restore_max_chars, 12000)
        self.assertEqual(
            tuple(self.config.compaction.restore_parts),
            DEFAULT_RESTORE_PARTS,
        )
        cfg_file = self.home / "config.toml"
        cfg_file.write_text('[compaction]\nrestore_parts = ["listener", "tasks", "instructions"]\n', encoding="utf-8")
        cfg = load_config(home=self.home)
        self.assertEqual(cfg.compaction.restore_parts, ["you", "tasks", "instructions"])

    def test_rpc_parity(self) -> None:
        for method in (
            "get_team_mission",
            "set_team_mission",
            "team_mission_history",
            "list_team_rules",
            "add_team_rule",
            "drop_team_rule",
            "team_rules_history",
            "update_compaction_restore",
        ):
            self.assertIn(method, ALLOWED_RPC_METHODS)
            self.assertTrue(callable(getattr(self.store, method)))

    def test_schema_v60_migration_from_59(self) -> None:
        with tempfile.TemporaryDirectory() as tmp2:
            home2 = Path(tmp2)
            cfg2 = load_config(home=home2)
            db_path = cfg2.db_path
            s = LocalStore(cfg2)
            s.close()
            # Simulate a v59 DB without team_mission/team_rules tables.
            conn = sqlite3.connect(str(db_path))
            conn.execute("DROP TABLE IF EXISTS team_mission")
            conn.execute("DROP TABLE IF EXISTS team_mission_history")
            conn.execute("DROP TABLE IF EXISTS team_rules")
            conn.execute("DROP TABLE IF EXISTS team_rules_history")
            conn.execute("PRAGMA user_version = 59")
            conn.commit()
            conn.close()
            s2 = LocalStore(cfg2)
            try:
                conn2 = sqlite3.connect(str(db_path))
                ver = conn2.execute("PRAGMA user_version").fetchone()[0]
                conn2.close()
                self.assertEqual(ver, SCHEMA_VERSION)
                s2.create_topic(name="t", description="test")
                m = s2.set_team_mission(topic="t", body="Ship cleanly.", changed_by="Arch")
                self.assertEqual(m["version"], 1)
                r = s2.add_team_rule(topic="t", text="No sleeps.", added_by="Arch", source="#123")
                self.assertEqual(r["rule_num"], 1)
            finally:
                s2.close()

    def test_framed_block_sections_order_and_creation_and_project(self) -> None:
        self._join(agent="Alice", sid="sess-alice", role="developer", cli="claude")
        self.store.create_managed_team(
            host="devbox",
            topic="dasteam",
            socket="dasteam",
            bridge_token="tok",
            prompt_template="Template for {name} role={role} team={team} listener={listener}",
        )
        proj = self.home / "repo"
        sub = proj / "pkg"
        sub.mkdir(parents=True)
        (proj / ".git").mkdir()
        (proj / "AGENTS.md").write_text("repo agents\n", encoding="utf-8")
        (sub / "CLAUDE.md").write_text("pkg claude\n", encoding="utf-8")

        self.store.add_managed_member(
            topic="dasteam",
            name="Alice",
            role="developer",
            cli="claude",
            cwd=str(sub),
            prompt="You are Alice. You may run opus=2.",
        )
        self.store.set_team_mission(topic="dasteam", body="Build reliable multi-agent coordination.", changed_by="Arch")
        self.store.add_team_rule(topic="dasteam", text="Keep hooks fail-open.", added_by="Arch", source="#131671")
        self.store.add_task(topic="dasteam", title="Fix framed block", assigner="Arch", owner="Alice")

        block = build_restore_block(self.store, self.config, session_id="sess-alice", cli="claude")
        self.assertTrue(block.startswith(COMPACTION_FRAME_START))
        self.assertIn(COMPACTION_PREFACE, block)
        self.assertTrue(block.endswith(COMPACTION_FRAME_END))
        self.assertIn(COMPACTION_FOOTER_LINE, block)
        self.assertIn("You are Alice. You may run opus=2.", block)
        self.assertIn("Build reliable multi-agent coordination.", block)
        self.assertIn("Keep hooks fail-open.", block)
        self.assertIn("#131671", block)
        self.assertNotIn("Project rules", block)
        self.assertNotIn("AGENTS.md", block)
        self.assertNotIn("CLAUDE.md", block)
        self.assertIn("Fix framed block", block)

        # Verify section ordering and verbatim reload-skills first line under Instructions.
        skills_line = (
            "A compaction drops what skills said: load the team skill again, "
            "and the skills your team rules name (none named: the skill of the repository you work in)."
        )
        self.assertIn(f"7. Instructions:\n{skills_line}\n", block)
        positions = [
            block.index("1. You:"),
            block.index("2. Created with:"),
            block.index("4. Team mission"),
            block.index("5. Team rules"),
            block.index("6. Your work:"),
            block.index("7. Instructions:"),
        ]
        self.assertEqual(positions, sorted(positions))

    def test_creation_uses_filled_template_when_no_explicit_prompt(self) -> None:
        self._join(agent="Bob", sid="sess-bob", role="developer", cli="claude")
        self.store.create_managed_team(
            host="devbox",
            topic="dasteam",
            socket="dasteam",
            bridge_token="tok",
            prompt_template="Hello {name} ({role}) on {team}; listen via {listener}",
        )
        self.store.add_managed_member(
            topic="dasteam",
            name="Bob",
            role="developer",
            cli="claude",
            cwd=str(self.home),
            prompt=None,
        )
        block = build_restore_block(self.store, self.config, session_id="sess-bob", cli="claude")
        self.assertIn("2. Created with:", block)
        self.assertIn("Hello Bob (developer) on dasteam;", block)

    def test_hand_joined_member_omits_creation_section(self) -> None:
        self._join(agent="Carol", sid="sess-carol", role="developer", cli="claude")
        block = build_restore_block(self.store, self.config, session_id="sess-carol", cli="claude")
        self.assertNotIn("2. Created with:", block)

    def test_subagent_mission_link_and_listener_status_flag(self) -> None:
        self._join(agent="Saturn", sid="sess-parent", role="manager", cli="agy")
        self.store.join_session(
            session_id="sub-1",
            agent="Saturn.child",
            topics=["dasteam"],
            cli="agy",
            host="devbox",
            role="developer",
            status="doing X",
        )
        self.store.set_team_mission(topic="dasteam", body="SECRET_LONG_MISSION_BODY_NOT_FOR_SUBAGENT", changed_by="Arch")
        block = build_restore_block(self.store, self.config, session_id="sub-1", cli="agy")
        self.assertIn("Team mission: `msg team mission`", block)
        self.assertNotIn("SECRET_LONG_MISSION_BODY_NOT_FOR_SUBAGENT", block)
        # Venus #133762: sub-agent listener hint must include --status.
        self.assertIn('msg wait --as Saturn.child --status "<status>"', block)

    MISSION = "# Mission of the team\n\n**Keep the build green.**\n\nSECOND_PARAGRAPH"

    def _brief_of(self, owner: str) -> str:
        task = self.store.add_task(
            topic="dasteam", title="Fix the parser", owner=owner, assigner="Saturn",
            brief={"goal": "Handle empty tokens.", "done": "Parser tests pass.", "cap": "30m"},
        )
        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(run_msg_cli(["--home", str(self.home), "brief", str(task["id"])]), 0)
        return buf.getvalue()

    def _team_docs(self, *, mission: bool, rules: bool) -> None:
        self._join(agent="Saturn", sid="sess-parent", role="manager")
        if mission:
            self.store.set_team_mission(topic="dasteam", body=self.MISSION, changed_by="Saturn")
        if rules:
            self.store.add_team_rule(topic="dasteam", text="Strict warnings", source="#131671", added_by="Saturn")
            self.store.add_team_rule(topic="dasteam", text="Ship on green", source="owner", added_by="Saturn")

    def _rules_text(self) -> str:
        """The rules as a member's standing context shows them (section 5, without its number)."""
        block = build_restore_block(self.store, self.config, session_id="sess-parent", cli="claude")
        return block.split("\n5. ", 1)[1].split("\n\n", 1)[0]

    MISSION_LINE = "Team mission (v1): **Keep the build green.** (`msg team mission`)"
    SHELL_LINE = f"- Shell: {SHELL_RULE}\n"

    def test_brief_shows_mission_line_and_rules(self) -> None:
        self._team_docs(mission=True, rules=True)
        rules = self._rules_text()
        self.assertRegex(rules, r"^Team rules \(2\):\n- #1 .*#131671\): Strict warnings\n- #2 .*owner\): Ship on green$")
        for owner in ("Saturn.child", "Saturn"):
            with self.subTest(owner=owner):
                brief = self._brief_of(owner)
                self.assertIn(f"{self.SHELL_LINE}\n{self.MISSION_LINE}\n{rules}\n", brief)
                self.assertNotIn("SECOND_PARAGRAPH", brief)
        self.assertIn(f"{rules}\n\n## Start\n", self._brief_of("Saturn.child"))

    def test_brief_shows_the_mission_line_without_rules(self) -> None:
        self._team_docs(mission=True, rules=False)
        brief = self._brief_of("Saturn.child")
        self.assertIn(f"{self.SHELL_LINE}\n{self.MISSION_LINE}\n\n## Start\n", brief)
        self.assertNotIn("Team rules", brief)

    def test_brief_shows_the_rules_without_a_mission(self) -> None:
        self._team_docs(mission=False, rules=True)
        brief = self._brief_of("Saturn.child")
        self.assertIn(f"{self.SHELL_LINE}\n{self._rules_text()}\n\n## Start\n", brief)
        self.assertNotIn("Team mission", brief)

    def test_brief_without_mission_and_rules_is_the_task_alone(self) -> None:
        self._team_docs(mission=False, rules=False)
        self.assertEqual(
            self._brief_of("Saturn"),
            "# Saturn: task #1 on team dasteam\n\n"
            "**Fix the parser** (task, medium priority)\n\n"
            "- Goal: Handle empty tokens.\n"
            "- Done when: Parser tests pass.\n"
            "- Time cap: 30m. At the cap, stop and report what you have.\n"
            "- Result to: Saturn\n" + self.SHELL_LINE,
        )
        brief = self._brief_of("Saturn.child")
        self.assertIn(f"{self.SHELL_LINE}\n## Start\n", brief)

    def test_join_shows_the_same_mission_line_as_the_brief(self) -> None:
        self._team_docs(mission=True, rules=False)
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = run_msg_cli(["--home", str(self.home), "join", "--as", "Newbie", "--topic", "dasteam",
                              "--role", "developer", "--session", "sess-newbie"])
        self.assertEqual(rc, 0, buf.getvalue())
        self.assertIn(f"  {self.MISSION_LINE}\n", buf.getvalue())
        self.assertNotIn("# Mission of the team", buf.getvalue())

    def test_brief_previews_rules_over_the_inline_limit(self) -> None:
        self._team_docs(mission=False, rules=True)
        self.store.add_team_rule(topic="dasteam", text="x" * 300, source="owner", added_by="Saturn")
        for i in range(TEAM_RULES_INLINE_LIMIT // 300):
            self.store.add_team_rule(topic="dasteam", text=f"LONG_{i} " + "y" * 300, source="owner", added_by="Saturn")
        brief = self._brief_of("Saturn.child")
        self.assertIn("Read full: `msg team rules`\n\n## Start\n", brief)
        self.assertIn("Strict warnings", brief)
        self.assertNotIn("LONG_5", brief)

    def test_subagent_block_carries_the_rules(self) -> None:
        self._team_docs(mission=True, rules=True)
        self.store.join_session(session_id="sub-1", agent="Saturn.child", topics=[], cli="claude", host="devbox")
        block = build_restore_block(self.store, self.config, session_id="sub-1", cli="claude")
        self.assertIn("(sub-agent of Saturn,", block)
        self.assertIn(f"\n\n5. {self._rules_text()}\n\n", block)

    def test_cut_order_never_cuts_you_or_creation(self) -> None:
        self._join(agent="Dana", sid="sess-dana", role="developer", cli="claude")
        self.store.create_managed_team(
            host="devbox",
            topic="dasteam",
            socket="dasteam",
            bridge_token="tok",
        )
        creation_text = "CREATION_MUST_SURVIVE_" + ("X" * 200)
        self.store.add_managed_member(
            topic="dasteam",
            name="Dana",
            role="developer",
            cli="claude",
            cwd=str(self.home),
            prompt=creation_text,
        )
        self.store.set_team_mission(topic="dasteam", body="M1\nM2\nM3\n" + ("M" * 1800), changed_by="Arch")
        for i in range(15):
            self.store.add_team_rule(topic="dasteam", text=f"Rule {i} " + ("R" * 120), added_by="Arch", source=f"#{i}")
        for i in range(20):
            self.store.add_task(topic="dasteam", title=f"Task {i} " + ("T" * 100), assigner="Arch", owner="Dana")

        # Force tight cap so work lists drop and mission/rules shorten, while creation stays whole.
        block = build_restore_block(self.store, self.config, session_id="sess-dana", cli="claude", max_chars=2400)
        self.assertLessEqual(len(block), 2400)
        self.assertIn("1. You:", block)
        self.assertIn(creation_text, block)
        self.assertIn("Read full: `msg team mission`", block)
        self.assertIn("Read full: `msg team rules`", block)
        self.assertNotIn("Task 19", block)

    def test_codex_cap_shortens_docs_keeps_creation(self) -> None:
        self._join(agent="Eve", sid="sess-eve", role="developer", cli="codex")
        self.store.create_managed_team(host="devbox", topic="dasteam", socket="dasteam", bridge_token="tok")
        creation_text = "CODEX_CREATION_WHOLE_" + ("C" * 300)
        self.store.add_managed_member(
            topic="dasteam",
            name="Eve",
            role="developer",
            cli="codex",
            cwd=str(self.home),
            prompt=creation_text,
        )
        self.store.set_team_mission(topic="dasteam", body="Mission line 1\nMission line 2\nMission line 3\nMission line 4", changed_by="Arch")
        self.store.add_team_rule(topic="dasteam", text="Rule one text", added_by="Arch", source="#1")
        block = build_restore_block(
            self.store,
            self.config,
            session_id="sess-eve",
            cli="codex",
            max_chars=CODEX_MAX_RESTORE_CHARS,
        )
        self.assertLessEqual(len(block), CODEX_MAX_RESTORE_CHARS)
        self.assertIn(creation_text, block)
        self.assertIn("Read full: `msg team mission`", block)
        self.assertIn("Read full: `msg team rules`", block)

    def test_waiting_lists_unread_only_not_read_unacked(self) -> None:
        self._join(agent="Alice", sid="sess-alice", role="developer", cli="claude")
        self._join(agent="Arch", sid="sess-arch", role="architect", cli="claude")
        t = self.store.add_task(topic="dasteam", title="Review task", assigner="Arch", owner="Alice")
        msg = self.store.send_message(
            topic="dasteam",
            sender="Arch",
            to=["Alice"],
            kind="request",
            subject="Please review PR #99",
            body="SUPER_SECRET_BODY_DO_NOT_LEAK",
            task_id=t["id"],
        )
        # Advance cursor so it is no longer unread, but do NOT ack it.
        self.store.check_inbox(agent="Alice", topics=["dasteam"], mode="direct", session_id="sess-alice", mark_read=True)
        block = build_restore_block(self.store, self.config, session_id="sess-alice", cli="claude")
        self.assertNotIn(f"#{msg['id']}", block)
        self.assertNotIn("Please review PR #99", block)
        self.assertNotIn("SUPER_SECRET_BODY_DO_NOT_LEAK", block)

    def test_msg_team_mission_rules_cli_history_broadcast_and_join(self) -> None:
        self._join(agent="Arch", sid="sess-arch", role="architect", cli="claude")
        self._join(agent="Dev", sid="sess-dev", role="developer", cli="claude")

        mission_file = self.home / "mission.md"
        mission_file.write_text("Deliver v60 cleanly.\nNo regressions.", encoding="utf-8")

        def run_msg(*argv: str) -> tuple[int, str]:
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = run_msg_cli(["--home", str(self.home), *argv])
            return rc, buf.getvalue()

        # Developer cannot edit mission/rules.
        rc, _ = run_msg("team", "mission", "--as", "Dev", "--topic", "dasteam", "--set", str(mission_file))
        self.assertNotEqual(rc, 0)
        rc, _ = run_msg("team", "rules", "--as", "Dev", "--topic", "dasteam", "--add", "Bad rule")
        self.assertNotEqual(rc, 0)

        # Architect sets mission, adds rule, drops rule.
        rc, out = run_msg("team", "mission", "--as", "Arch", "--topic", "dasteam", "--set", str(mission_file))
        self.assertEqual(rc, 0, out)
        self.assertIn("v1", out)

        rc, out = run_msg("team", "mission", "--topic", "dasteam")
        self.assertEqual(rc, 0)
        self.assertIn("Deliver v60 cleanly.", out)

        rc, out = run_msg("team", "mission", "--topic", "dasteam", "--history")
        self.assertEqual(rc, 0)
        self.assertIn("v1", out)

        rc, out = run_msg("team", "rules", "--as", "Arch", "--topic", "dasteam", "--add", "Strict warnings", "--source", "#131671")
        self.assertEqual(rc, 0, out)
        self.assertIn("#1", out)

        rc, out = run_msg("team", "rules", "--topic", "dasteam")
        self.assertEqual(rc, 0)
        self.assertIn("#1", out)
        self.assertIn("source=#131671", out)
        self.assertIn("Strict warnings", out)

        rc, out = run_msg("team", "rules", "--as", "Arch", "--topic", "dasteam", "--drop", "1", "--why", "replaced")
        self.assertEqual(rc, 0, out)

        rc, out = run_msg("team", "rules", "--topic", "dasteam", "--history")
        self.assertEqual(rc, 0)
        self.assertIn("add", out)
        self.assertIn("drop", out)
        self.assertIn("why=replaced", out)

        # Broadcasts announced each change once (mission v1 + rule add + rule drop = 3).
        msgs = self.store.recent_messages(topics=["dasteam"], limit=10)
        subjects = [m["subject"] for m in msgs]
        self.assertTrue(any("Team mission updated (v1)" in s for s in subjects))
        self.assertTrue(any("Team rule #1 added" in s for s in subjects))
        self.assertTrue(any("Team rule #1 dropped" in s for s in subjects))

        # msg join prints compact mission & rules.
        self.store.add_team_rule(topic="dasteam", text="Active rule", added_by="Arch", source="#2")
        rc, out = run_msg("join", "--as", "Newbie", "--topic", "dasteam", "--role", "developer", "--session", "sess-newbie")
        self.assertEqual(rc, 0, out)
        self.assertIn("mission (v1): Deliver v60 cleanly.", out)
        self.assertIn("rules: 1 active", out)

    def test_compact_hook_timeout_2s_and_records_metrics(self) -> None:
        self.assertEqual(COMPACT_HOOK_TIMEOUT_S, 2.0)
        self.assertEqual(HOOK_STORE_TIMEOUT_S, 0.4)
        self._join(agent="Alice", sid="sess-alice", role="developer", cli="claude")
        rec = self.store.record_compaction(
            member="Alice",
            cli="claude",
            trigger="automatic",
            summary_size=500,
            session_id="sess-alice",
            metadata={"source": "post-compact"},
        )
        res = evaluate_compact("claude", {"session_id": "sess-alice"}, self.config)
        self.assertIsNotNone(res)
        block = res["hookSpecificOutput"]["additionalContext"]
        rows = self.store.list_compactions(member="Alice", limit=5)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["id"], rec["id"])
        self.assertEqual(rows[0]["restore_size"], len(block))
        self.assertIsInstance(rows[0]["metadata"]["restore_elapsed_ms"], int)
        self.assertFalse(rows[0]["metadata"]["restore_timed_out"])

        # Simulate timeout -> records timed_out=True and still exits 0.
        def slow_eval(*args, **kwargs):
            time.sleep(0.5)
            return None

        with (
            mock.patch("dasteam.adapters.compaction_hook.COMPACT_HOOK_TIMEOUT_S", 0.05),
            mock.patch("dasteam.adapters.compaction_hook.evaluate_compact", side_effect=slow_eval),
            mock.patch("sys.stdin", io.StringIO(json.dumps({"session_id": "sess-alice"}))),
            redirect_stdout(io.StringIO()),
        ):
            rc = run_compaction_hook_cli("compact", "claude", self.config)
        self.assertEqual(rc, 0)
        rows = self.store.list_compactions(member="Alice", limit=5)
        self.assertTrue(rows[0]["metadata"]["restore_timed_out"])
