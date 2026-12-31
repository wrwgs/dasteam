# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Levels by model and reasoning effort: the level table, the effort a session reports or declares,
and the level `msg who` shows."""

from __future__ import annotations

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

from dasteam.adapters.stop_hook import evaluate_stop_hook, transcript_model_effort, turn_model_effort
from dasteam.adapters.subagent_hook import agent_effort, evaluate_subagent_start
from dasteam.config import load_config
from dasteam.levels import LevelTable, effort_in_model
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.db import LocalStore
from dasteam.util import UsageError

os.environ["DASTEAM_CGROUP"] = "off"


class TestLevelTable(unittest.TestCase):
    def test_default_table_matches_whole_parts_of_the_model_case_ignored(self) -> None:
        t = LevelTable.from_config(None)
        self.assertEqual(t.levels(), [8, 7, 6, 5, 4])
        self.assertEqual(t.level_of("claude-fable-5-2"), 8)
        self.assertEqual(t.level_of("gpt-6.3-ASTRA"), 7)
        self.assertEqual(t.level_of("Claude-Opus-5-5", "high"), 6)
        self.assertEqual(t.level_of("Gemini 4 Neon (Medium)"), 6)
        self.assertEqual(t.level_of("kimi-k3.1"), 5)
        self.assertEqual(t.level_of("gpt-6.2-sol"), 5)
        self.assertEqual(t.level_of("claude-sonnet-5-5"), 4)
        self.assertEqual(t.level_of("terra-2"), 4)
        self.assertIsNone(t.level_of("claude-haiku-5-5"))  # unknown: no level
        self.assertIsNone(t.level_of(None))
        self.assertEqual(t.level_of("vendor/kimi.k3"), 5)
        self.assertEqual(t.level_of("claude-opus-5-5[1m]"), 6)
        self.assertIsNone(t.level_of("solar-1"))  # `sol` is no whole part of it
        self.assertEqual(t.level_of("solar-sol"), 5)

    def test_the_most_specific_entry_wins(self) -> None:
        t = LevelTable.from_config({"L6": ["opus"], "L7": ["opus@max"], "L5": ["sonnet", "claude-sonnet-5-5@max"],
                                    "L8": ["sonnet-5-5"]})
        self.assertEqual(t.level_of("claude-opus-5-5", "max"), 7)  # the effort-specific row
        self.assertEqual(t.level_of("claude-opus-5-5", "high"), 6)  # another effort: the model-only row
        self.assertEqual(t.level_of("claude-opus-5-5", None), 6)  # unknown effort: the model-only row
        self.assertEqual(t.level_of("claude-opus-5-5", "bogus"), 6)
        self.assertEqual(t.level_of("claude-sonnet-5-5", "high"), 8)  # the longer model name
        self.assertEqual(t.level_of("claude-sonnet-5-5", "max"), 5)  # an effort row before any model-only row
        # The effort an agy model name carries counts as its effort.
        g = LevelTable.from_config({"L6": ["neon"], "L7": ["neon@high"]})
        self.assertEqual(g.level_of("Gemini 4 Neon (High)"), 7)
        self.assertEqual(g.level_of("Gemini 4 Neon (Medium)"), 6)
        self.assertEqual(effort_in_model("Gemini 4 Neon (Medium)"), "medium")
        self.assertIsNone(effort_in_model("claude-opus-5-5"))

    def test_config_levels_section_and_invalid_tables(self) -> None:
        with tempfile.TemporaryDirectory() as d:
            home = Path(d)
            (home / "config.toml").write_text('[levels]\nL6 = ["opus"]\nL7 = ["opus@max"]\n', encoding="utf-8")
            cfg = load_config(home=home, allow_unsafe_fs=True)
        self.assertEqual(cfg.levels.levels(), [7, 6])
        self.assertEqual(cfg.levels.level_of("claude-opus-5-5", "max"), 7)
        for bad in ({"6": ["opus"]}, {"L6": "opus"}, {"L6": ["opus@turbo"]}, {"L6": ["@max"]}):
            with self.assertRaises(ValueError):
                LevelTable.from_config(bad)
        with self.assertRaises(UsageError):
            LevelTable.from_config(None).parse_level("L9")


class TestSessionLevels(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name) / "home"
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")
        self.fake_home = Path(self.tmp.name) / "user"
        self.fake_home.mkdir()
        self.home_patch = mock.patch("pathlib.Path.home", return_value=self.fake_home)
        self.home_patch.start()

    def tearDown(self) -> None:
        self.home_patch.stop()
        self.store.close()
        self.tmp.cleanup()

    def msg(self, *argv: str, session: str = "h-sid") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err), mock.patch.dict(
                "os.environ", {"CLAUDE_CODE_SESSION_ID": session, "DASTEAM_CLI": "claude"}):
            rc = msg_cli(["--home", str(self.home), *argv])
        return rc, out.getvalue(), err.getvalue()

    def row(self, agent: str) -> dict:
        return next(r for r in self.store.who(topic="team-t", include_all=True) if r["agent"] == agent)

    def test_unknown_model_has_no_level_until_the_session_declares_one(self) -> None:
        rc, out, err = self.msg("join", "--as", "Hector", "--topic", "team-t", "--model", "claude-haiku-5-5")
        self.assertEqual(rc, 0, err)
        self.assertIn("no level: the level table has none for claude-haiku-5-5", out)
        self.assertIsNone(self.row("Hector")["level"])
        rc, out, err = self.msg("join", "--as", "Hector", "--topic", "team-t", "--level", "L6")
        self.assertEqual(rc, 0, err)
        self.assertIn("claude-haiku-5-5 L6", out)
        self.assertEqual(self.row("Hector")["level"], 6)
        # The table is authoritative: a model it knows has the table's level, whatever was declared.
        self.store.touch_turn(session_id="h-sid", model="claude-sonnet-5-5")
        self.assertEqual(self.row("Hector")["level"], 4)
        rc, _, err = self.msg("join", "--as", "Hector", "--topic", "team-t", "--level", "L9")
        self.assertNotEqual(rc, 0)
        self.assertIn("'L9' is no level: the levels are L8, L7, L6, L5, L4", err)

    def test_effort_from_join_shown_in_who_and_used_for_the_level(self) -> None:
        (self.home / "config.toml").write_text('[levels]\nL6 = ["opus"]\nL7 = ["opus@max"]\n', encoding="utf-8")
        self.store.config.levels = load_config(home=self.home, allow_unsafe_fs=True).levels
        rc, out, err = self.msg("join", "--as", "Hector", "--topic", "team-t", "--model", "claude-opus-5-5",
                                "--effort", "max")
        self.assertEqual(rc, 0, err)
        self.assertIn("claude-opus-5-5@max L7", out)
        self.assertEqual((self.row("Hector")["effort"], self.row("Hector")["level"]), ("max", 7))
        _, who, _ = self.msg("who")
        self.assertIn("claude-opus-5-5@max L7", who)
        # The effort its CLI reports at a turn end replaces the declared one.
        self.store.touch_turn(session_id="h-sid", model="claude-opus-5-5", effort="high")
        self.assertEqual(self.row("Hector")["model_label"], "claude-opus-5-5@high L6")
        rc, _, err = self.msg("join", "--as", "Hector", "--topic", "team-t", "--effort", "turbo")
        self.assertNotEqual(rc, 0)
        self.assertIn("invalid effort 'turbo' (expected low|medium|high|xhigh|max)", err)

    def test_efforts_the_clis_report(self) -> None:
        d = Path(self.tmp.name)
        claude = d / "claude.jsonl"
        claude.write_text('{"type":"assistant","effort":"xhigh","message":{"model":"claude-opus-5-5"}}\n', encoding="utf-8")
        codex = d / "codex.jsonl"
        codex.write_text('{"type":"turn_context","payload":{"model":"gpt-6.3-astra","effort":"high"}}\n', encoding="utf-8")
        self.assertEqual(transcript_model_effort(str(claude)), ("claude-opus-5-5", "xhigh"))
        self.assertEqual(transcript_model_effort(str(codex)), ("gpt-6.3-astra", "high"))
        # agy reports the effort in its model name; the roster reads it from there.
        self.assertEqual(turn_model_effort({"modelName": "Gemini 4 Neon (Medium)"}), ("Gemini 4 Neon (Medium)", None))
        self.store.join_session(session_id="g-sid", agent="Gaia", topics=["team-t"], cli="agy",
                                model="Gemini 4 Neon (Medium)")
        self.assertEqual(self.row("Gaia")["model_label"], "Gemini 4 Neon (Medium)@medium L6")
        # A turn end records model and effort of a member.
        self.store.join_session(session_id="h-sid", agent="Hector", topics=["team-t"], cli="claude")
        self.store.update_status(agent="Hector", status="coding", session_id="h-sid")
        with mock.patch.dict("os.environ", {"DASTEAM_STOP_HOOK": "on"}):
            evaluate_stop_hook("claude", {"session_id": "h-sid", "transcript_path": str(claude)}, self.cfg)
        self.assertEqual(self.row("Hector")["model_label"], "claude-opus-5-5@xhigh L6")

    def test_subagent_notice_names_the_effort_of_its_definition_or_the_settings(self) -> None:
        self.store.join_session(session_id="p-sid", agent="Priam", topics=["team-t"], model="claude-opus-5-5")
        proj = Path(self.tmp.name) / "proj"
        agents = proj / ".claude" / "agents"
        agents.mkdir(parents=True)
        (agents / "deep.md").write_text("---\nname: deep\nmodel: inherit\neffort: max\n---\n", encoding="utf-8")
        (agents / "plain.md").write_text("---\nname: plain\nmodel: claude-sonnet-5-5\n---\n", encoding="utf-8")
        self.assertEqual(agent_effort("deep", str(proj), "claude-opus-5-5"), "max")
        self.assertIsNone(agent_effort("plain", str(proj), "claude-sonnet-5-5"))
        (self.fake_home / ".claude").mkdir()
        (self.fake_home / ".claude" / "settings.json").write_text(json.dumps(
            {"effortLevel": "medium", "modelSettings": {"claude-sonnet-5-5": {"effortLevel": "low"}}}), encoding="utf-8")
        self.assertEqual(agent_effort("plain", str(proj), "claude-sonnet-5-5"), "low")
        self.assertEqual(agent_effort("plain", str(proj), "claude-other"), "medium")
        payload = {"session_id": "p-sid", "agent_id": "agent-1", "agent_type": "deep", "cwd": str(proj)}
        ctx = evaluate_subagent_start(payload, self.cfg)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("--subagent-id agent-1 --model claude-opus-5-5 --effort max --status", ctx)


class TestLevelTexts(unittest.TestCase):
    ROOT = Path(__file__).resolve().parents[1]

    def test_the_team_skill_defines_levels_by_model_and_no_text_shows_a_plain_free(self) -> None:
        manager = (self.ROOT / "skills" / "team" / "references" / "manager.md").read_text(encoding="utf-8")
        self.assertNotIn("L5 senior", manager)
        for row in ("| L8 | Fable | architecture, soundness, the hardest diagnosis |",
                    "| L7 | Astra | difficult implementation and review |",
                    "| L6 | Opus, Neon | specified implementation and tests |",
                    "| L5 | Kimi, Sol | well-designed, bounded implementation tasks and tests |",
                    "| L4 | Sonnet, Terra | mechanical, well-specified work: runs, gates, ports, tables |"):
            self.assertIn(row, manager)
        self.assertIn("Roles are separate from levels.", manager)
        skill = (self.ROOT / "skills" / "team" / "SKILL.md").read_text(encoding="utf-8")
        self.assertIn('`msg wait --status "waiting on Y" --free L6=1`', skill)
        self.assertIn('| Claude Code, agy | `msg wait --status "..." --free L6=1`', skill)
        # Every text that tells an agent how to declare uses levels.
        texts = [p for d in ("skills", "src") for p in (self.ROOT / d).rglob("*") if p.suffix in (".md", ".py", ".html")]
        texts += [self.ROOT / "README.md", self.ROOT / "DESIGN.md"]
        texts.extend((self.ROOT / "docs").rglob("*.md"))
        offenders = [str(p.relative_to(self.ROOT)) for p in texts
                     if any(f in p.read_text(encoding="utf-8") for f in ("--free <n>", "--free N]", "--free N "))]
        self.assertEqual(offenders, [])
        from dasteam.daemon import recovery
        from dasteam.util import mailbox_command
        self.assertIn("`--free L6=1`", recovery.NOTICE)
        self.assertEqual(mailbox_command("check", {"agent": "hector", "role": "developer"}),
                         'msg check --status "..." --free L6=1')


if __name__ == "__main__":
    unittest.main()
