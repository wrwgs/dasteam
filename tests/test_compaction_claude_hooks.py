# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Compaction Step 2: Claude compaction hooks + install.py wiring."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam import cli as dasteam_cli
from dasteam.adapters.compaction_hook import (
    MAX_SUMMARY_INSTRUCTIONS_CHARS,
    evaluate_compact,
    evaluate_postcompact,
    evaluate_precompact,
)
from dasteam.adapters.install import install_cli_integrations
from dasteam.compaction import COMPACTION_FOOTER_LINE, COMPACTION_FRAME_END
from dasteam.config import load_config
from dasteam.store.db import LocalStore


class CompactionClaudeHooksTests(unittest.TestCase):
    def setUp(self) -> None:
        env = mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "", "DASTEAM_COMPACTION_HOOK": ""})
        env.start()
        self.addCleanup(env.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name) / "dasteam"
        self.home.mkdir()
        (self.home / "config.toml").write_text('[web]\nas = "Owner"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("core")
        self.store.join_session(
            session_id="sess-c1",
            agent="Saturn",
            topics=["core"],
            cli="claude",
            role="developer",
            status="implementing compaction step 2",
        )
        self.store.join_session(
            session_id="sess-v1",
            agent="Venus",
            topics=["core"],
            cli="claude",
            role="architect",
        )

    def _run_hook_cli(self, event: str, payload: str | dict[str, object]) -> tuple[int, str]:
        raw = payload if isinstance(payload, str) else json.dumps(payload)
        buf = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(raw)), contextlib.redirect_stdout(buf):
            rc = dasteam_cli.run_cli(["--home", str(self.home), "hook", event, "claude"])
        return rc, buf.getvalue()

    def test_compact_restores_ids_states_titles_only_via_cli(self) -> None:
        task = self.store.add_task(
            topic="core",
            title="Wire Claude hooks",
            owner="Saturn",
            assigner="Venus",
            summary="SECRET_SUMMARY_BODY",
        )
        self.store.send_message(
            topic="core",
            sender="Venus",
            to=["Saturn"],
            kind="request",
            subject="Check hook schema",
            body="SECRET_MAIL_BODY",
            task_id=task["id"],
        )
        rc, out = self._run_hook_cli(
            "compact",
            {"session_id": "sess-c1", "source": "compact", "transcript_path": "/tmp/t.jsonl"},
        )
        self.assertEqual(rc, 0)
        data = json.loads(out)
        hso = data["hookSpecificOutput"]
        self.assertEqual(hso["hookEventName"], "SessionStart")
        ctx = hso["additionalContext"]
        self.assertIn("1. You: Saturn (role=developer, team=core,", ctx)
        self.assertIn(f"#{task['id']} [assigned] Wire Claude hooks", ctx)
        self.assertIn("Check hook schema", ctx)
        self.assertIn("8. Instructions:\n", ctx)
        self.assertIn("transcript: /tmp/t.jsonl", ctx)
        self.assertIn(COMPACTION_FOOTER_LINE, ctx)
        self.assertTrue(ctx.endswith(COMPACTION_FRAME_END))
        self.assertNotIn("SECRET_SUMMARY_BODY", ctx)
        self.assertNotIn("SECRET_MAIL_BODY", ctx)

    def test_compact_unjoined_disabled_and_kill_switch(self) -> None:
        # Unjoined session
        self.assertIsNone(evaluate_compact("claude", {"session_id": "unknown"}, self.cfg))

        # Kill switches
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_compact("claude", {"session_id": "sess-c1"}, self.cfg))
        with mock.patch.dict(os.environ, {"DASTEAM_COMPACTION_HOOK": "0"}):
            self.assertIsNone(evaluate_compact("claude", {"session_id": "sess-c1"}, self.cfg))

        # Live config.toml override: restore = false
        (self.home / "config.toml").write_text("[compaction.claude]\nrestore = false\n", encoding="utf-8")
        rc, out = self._run_hook_cli("compact", {"session_id": "sess-c1", "source": "compact"})
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")

    def test_precompact_default_off_override_and_cap(self) -> None:
        # Default text
        rc, out = self._run_hook_cli("precompact", {"session_id": "sess-c1", "trigger": "auto"})
        self.assertEqual(rc, 0)
        self.assertIn("under 8,000 characters", out)

        # Unjoined session emits nothing
        self.assertEqual(evaluate_precompact("claude", {"session_id": "not-joined"}, self.cfg), "")

        # Non-Claude CLI emits nothing
        self.assertEqual(evaluate_precompact("codex", {"session_id": "sess-c1"}, self.cfg), "")

        # Off switch via config.toml
        (self.home / "config.toml").write_text(
            '[compaction]\nsummary_instructions = "off"\n', encoding="utf-8"
        )
        rc, out = self._run_hook_cli("precompact", {"session_id": "sess-c1"})
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")

        # Custom override file with placeholders + role override + 10k char cap
        base = Path(self.tmp.name) / "summary.txt"
        role_override = Path(f"{base}.developer")
        base.write_text("base", encoding="utf-8")
        role_override.write_text("Keep {name} ({role}/{team}/{cli}) rules. " + "x" * 12_000, encoding="utf-8")
        (self.home / "config.toml").write_text(
            f'[compaction.claude]\nsummary_instructions = "{base}"\n', encoding="utf-8"
        )
        cfg2 = load_config(home=self.home)
        text = evaluate_precompact("claude", {"session_id": "sess-c1"}, cfg2)
        self.assertIn("Keep Saturn (developer/core/claude) rules.", text)
        self.assertEqual(len(text), MAX_SUMMARY_INSTRUCTIONS_CHARS)

    def test_postcompact_records_event_and_respects_record_flag(self) -> None:
        rc, out = self._run_hook_cli(
            "postcompact",
            {
                "session_id": "sess-c1",
                "trigger": "manual",
                "compact_summary": "A" * 1234,
                "tokens_before": 150000,
                "tokens_after": 11000,
                "restore_size": 950,
            },
        )
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")

        rows = self.store.list_compactions(member="Saturn")
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["cli"], "claude")
        self.assertEqual(r["trigger"], "manual")
        self.assertEqual(r["summary_size"], 1234)
        self.assertEqual(r["restore_size"], 950)
        self.assertEqual(r["tokens_before"], 150000)
        self.assertEqual(r["tokens_after"], 11000)
        self.assertEqual(r["session_id"], "sess-c1")
        self.assertEqual(r["metadata"], {"source": "post-compact"})

        # Default auto trigger mapping
        ev = evaluate_postcompact("claude", {"session_id": "sess-c1", "trigger": "auto"}, self.cfg)
        self.assertIsNotNone(ev)
        self.assertEqual(ev["trigger"], "automatic")

        # record = false skips recording
        (self.home / "config.toml").write_text("[compaction.claude]\nrecord = false\n", encoding="utf-8")
        rc, out = self._run_hook_cli("postcompact", {"session_id": "sess-c1", "trigger": "manual"})
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertEqual(len(self.store.list_compactions(member="Saturn")), 2)

        # Unjoined session skipped
        self.assertIsNone(evaluate_postcompact("claude", {"session_id": "unknown"}, self.cfg))

    def test_fail_open_on_bad_json_errors_and_timeout(self) -> None:
        # Malformed stdin JSON
        for event in ("compact", "precompact", "postcompact"):
            rc, out = self._run_hook_cli(event, "{not json")
            self.assertEqual(rc, 0)
            self.assertEqual(out, "")

        # Store exception
        with mock.patch("dasteam.adapters.compaction_hook.open_store_fast", side_effect=RuntimeError("boom")):
            for event in ("compact", "precompact", "postcompact"):
                rc, out = self._run_hook_cli(event, {"session_id": "sess-c1"})
                self.assertEqual(rc, 0)
                self.assertEqual(out, "")

        # Slow store bounded by ~2s daemon thread join (`compact` hook timeout).
        def _hang(*_args: object, **_kwargs: object) -> None:
            time.sleep(3.0)

        t0 = time.monotonic()
        with mock.patch("dasteam.adapters.compaction_hook.evaluate_compact", side_effect=_hang):
            rc, out = self._run_hook_cli("compact", {"session_id": "sess-c1"})
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertLess(elapsed, 2.8)


class CompactionClaudeSubagentTests(unittest.TestCase):
    def setUp(self) -> None:
        env = mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "", "DASTEAM_COMPACTION_HOOK": ""})
        env.start()
        self.addCleanup(env.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.home = Path(self.tmp.name) / "dasteam"
        self.home.mkdir()
        (self.home / "config.toml").write_text('[web]\nas = "Owner"\n', encoding="utf-8")
        self.cfg = load_config(home=self.home)
        self.store = LocalStore(self.cfg)
        self.addCleanup(self.store.close)
        self.store.create_topic("core")
        self.store.join_session(
            session_id="sess-iris",
            agent="Iris",
            topics=["core"],
            cli="claude",
            role="manager",
            status="managing team",
        )
        self.store.join_session(
            session_id="agent-words-1",
            agent="Iris.words",
            topics=["core"],
            cli="claude",
            role="developer",
            status="editing word list",
        )

    def _run_hook_cli(self, event: str, payload: dict[str, object]) -> tuple[int, str]:
        buf = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(json.dumps(payload))), contextlib.redirect_stdout(buf):
            rc = dasteam_cli.run_cli(["--home", str(self.home), "hook", event, "claude"])
        return rc, buf.getvalue()

    def test_compact_subagent_gets_own_block_and_brief(self) -> None:
        parent_task = self.store.add_task(
            topic="core",
            title="PARENT_SECRET_TASK",
            owner="Iris",
            assigner="Iris",
        )
        self.store.send_message(
            topic="core",
            sender="Iris",
            to=["Iris"],
            kind="request",
            subject="PARENT_SECRET_MAIL",
            body="parent body",
            task_id=parent_task["id"],
        )
        sub_task = self.store.add_task(
            topic="core",
            title="Fix words parser",
            owner="Iris.words",
            assigner="Iris",
            summary="SUB_SECRET_SUMMARY",
            brief={
                "goal": "Handle empty tokens cleanly.",
                "done": "All parser unit tests pass.",
                "cap": "30m",
                "tree": "/tmp/tree",
                "checks": "test_words.py",
                "result_to": "Iris",
            },
        )
        self.store.send_message(
            topic="core",
            sender="Iris",
            to=["Iris.words"],
            kind="request",
            subject="Own sub-agent note",
            body="SUB_MAIL_BODY",
            task_id=sub_task["id"],
        )

        # Sub-agent payload carries parent's session_id plus its own agent_id/agent_type.
        rc, out = self._run_hook_cli(
            "compact",
            {
                "session_id": "sess-iris",
                "agent_id": "agent-words-1",
                "agent_type": "general-purpose",
                "source": "compact",
            },
        )
        self.assertEqual(rc, 0)
        self.assertTrue(out.strip())
        ctx = json.loads(out)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("1. You: Iris.words (sub-agent of Iris,", ctx)
        self.assertIn("msg wait --as Iris.words", ctx)
        self.assertIn("msg digest --as Iris.words", ctx)
        self.assertIn(f"#{sub_task['id']}", ctx)
        self.assertIn("Fix words parser", ctx)
        self.assertIn("Goal: Handle empty tokens cleanly.", ctx)
        self.assertIn("Done when: All parser unit tests pass.", ctx)
        self.assertIn("Time cap: 30m.", ctx)
        self.assertIn("Own sub-agent note", ctx)
        # Never leaks parent's identity, tasks, mail, or listener command.
        self.assertNotIn("1. You: Iris ", ctx)
        self.assertNotIn("PARENT_SECRET_TASK", ctx)
        self.assertNotIn("PARENT_SECRET_MAIL", ctx)
        self.assertNotIn("SUB_SECRET_SUMMARY", ctx)
        self.assertNotIn("SUB_MAIL_BODY", ctx)
        self.assertNotIn("role=manager", ctx)

    def test_compact_subagent_no_open_task_reports_to_parent(self) -> None:
        rc, out = self._run_hook_cli(
            "compact",
            {"session_id": "sess-iris", "agent_id": "agent-words-1", "agent_type": "general-purpose"},
        )
        self.assertEqual(rc, 0)
        ctx = json.loads(out)["hookSpecificOutput"]["additionalContext"]
        self.assertIn("1. You: Iris.words (sub-agent of Iris,", ctx)
        self.assertIn("No open task assigned", ctx)
        self.assertIn("Report to Iris", ctx)

    def test_unknown_agent_id_or_bare_agent_type_never_falls_back_to_parent(self) -> None:
        for payload in (
            {"session_id": "sess-iris", "agent_id": "unknown-agent-xyz", "agent_type": "general-purpose"},
            {"session_id": "sess-iris", "agent_id": "unknown-agent-xyz"},
            {"session_id": "sess-iris", "agent_type": "general-purpose"},
        ):
            self.assertIsNone(evaluate_compact("claude", payload, self.cfg))
            self.assertEqual(evaluate_precompact("claude", payload, self.cfg), "")
            self.assertIsNone(evaluate_postcompact("claude", payload, self.cfg))
        self.assertEqual(self.store.list_compactions(member="Iris"), [])
        self.assertEqual(self.store.list_compactions(member="Iris.words"), [])

    def test_precompact_subagent_uses_subagent_override_and_name(self) -> None:
        base = Path(self.tmp.name) / "summary.txt"
        base.write_text("BASE {name}", encoding="utf-8")
        Path(f"{base}.developer").write_text("ROLE {name}", encoding="utf-8")
        Path(f"{base}.subagent").write_text("SUBAGENT {name} ({role}/{team})", encoding="utf-8")
        (self.home / "config.toml").write_text(
            f'[compaction.claude]\nsummary_instructions = "{base}"\n', encoding="utf-8"
        )
        cfg = load_config(home=self.home)
        text = evaluate_precompact(
            "claude",
            {"session_id": "sess-iris", "agent_id": "agent-words-1", "agent_type": "general-purpose"},
            cfg,
        )
        self.assertEqual(text, "SUBAGENT Iris.words (developer/core)")

    def test_compact_subagent_uses_subagent_instructions_override(self) -> None:
        base = Path(self.tmp.name) / "instr.txt"
        base.write_text("BASE_INSTR {name}", encoding="utf-8")
        Path(f"{base}.developer").write_text("ROLE_INSTR {name}", encoding="utf-8")
        Path(f"{base}.subagent").write_text("SUBAGENT_INSTR {name}", encoding="utf-8")
        (self.home / "config.toml").write_text(
            f'[compaction.claude]\ninstructions = "{base}"\n', encoding="utf-8"
        )
        cfg = load_config(home=self.home)
        res = evaluate_compact(
            "claude",
            {"session_id": "sess-iris", "agent_id": "agent-words-1", "agent_type": "general-purpose"},
            cfg,
        )
        self.assertIsNotNone(res)
        ctx = res["hookSpecificOutput"]["additionalContext"]
        self.assertIn("SUBAGENT_INSTR Iris.words", ctx)
        self.assertNotIn("ROLE_INSTR", ctx)

    def test_postcompact_records_under_subagent_not_parent(self) -> None:
        rc, out = self._run_hook_cli(
            "postcompact",
            {
                "session_id": "sess-iris",
                "agent_id": "agent-words-1",
                "agent_type": "general-purpose",
                "trigger": "automatic",
                "compact_summary": "S" * 500,
            },
        )
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertEqual(self.store.list_compactions(member="Iris"), [])
        rows = self.store.list_compactions(member="Iris.words")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["session_id"], "agent-words-1")
        self.assertEqual(rows[0]["summary_size"], 500)


class CompactionClaudeInstallTests(unittest.TestCase):
    def test_install_idempotent_and_preserves_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "home"
            shared_dir = Path(td) / "shared"
            fake_home.mkdir()
            shared_dir.mkdir()
            (fake_home / ".claude").mkdir()
            real_settings = shared_dir / "settings.json"
            real_settings.write_text(json.dumps({"keep": True}), encoding="utf-8")
            settings_link = fake_home / ".claude" / "settings.json"
            settings_link.symlink_to(real_settings)

            install_cli_integrations(["claude"], home_dir=fake_home)
            self.assertTrue(settings_link.is_symlink())
            self.assertEqual(settings_link.resolve(), real_settings.resolve())

            data = json.loads(real_settings.read_text(encoding="utf-8"))
            self.assertTrue(data["keep"])
            hooks = data["hooks"]
            for key, event, matcher in (
                ("SessionStart", "compact", "compact"),
                ("PreCompact", "precompact", None),
                ("PostCompact", "postcompact", None),
            ):
                entries = hooks[key]
                self.assertEqual(len(entries), 1)
                if matcher is not None:
                    self.assertEqual(entries[0]["matcher"], matcher)
                else:
                    self.assertNotIn("matcher", entries[0])
                self.assertTrue(entries[0]["hooks"][0]["command"].endswith(f"hook {event} claude"))

            # Idempotent on re-run
            actions = install_cli_integrations(["claude"], home_dir=fake_home)
            self.assertTrue(any("SessionStart hook unchanged" in a for a in actions))
            self.assertTrue(any("PreCompact hook unchanged" in a for a in actions))
            self.assertTrue(any("PostCompact hook unchanged" in a for a in actions))
            data2 = json.loads(real_settings.read_text(encoding="utf-8"))
            for key in ("SessionStart", "PreCompact", "PostCompact"):
                self.assertEqual(len(data2["hooks"][key]), 1)


if __name__ == "__main__":
    unittest.main()
