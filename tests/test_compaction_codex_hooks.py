# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Compaction Step 3: Codex compaction hooks + install.py wiring."""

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
    CODEX_MAX_RESTORE_CHARS,
    _compact_trace_path,
    evaluate_compact,
    evaluate_postcompact,
)
from dasteam.adapters.install import install_cli_integrations
from dasteam.compaction import COMPACTION_FOOTER_LINE, COMPACTION_FRAME_END, COMPACTION_FRAME_START
from dasteam.config import load_config
from dasteam.msg import cli as msg_cli
from dasteam.store.db import LocalStore


class CompactionCodexHooksTests(unittest.TestCase):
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
            session_id="sess-x1",
            agent="Mars",
            topics=["core"],
            cli="codex",
            role="developer",
            status="implementing compaction step 3",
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
            rc = dasteam_cli.run_cli(["--home", str(self.home), "hook", event, "codex"])
        return rc, buf.getvalue()

    def test_compact_restores_ids_states_titles_only_via_cli(self) -> None:
        task = self.store.add_task(
            topic="core",
            title="Wire Codex hooks",
            owner="Mars",
            assigner="Venus",
            summary="SECRET_SUMMARY_BODY",
        )
        self.store.send_message(
            topic="core",
            sender="Venus",
            to=["Mars"],
            kind="request",
            subject="Check Codex hook schema",
            body="SECRET_MAIL_BODY",
            task_id=task["id"],
        )
        rc, out = self._run_hook_cli(
            "compact",
            {"session_id": "sess-x1", "source": "compact", "transcript_path": "/tmp/codex.jsonl"},
        )
        self.assertEqual(rc, 0)
        data = json.loads(out)
        hso = data["hookSpecificOutput"]
        self.assertEqual(hso["hookEventName"], "SessionStart")
        ctx = hso["additionalContext"]
        self.assertIn("1. You: Mars (role=developer, team=core,", ctx)
        self.assertIn(f"#{task['id']} [assigned] Wire Codex hooks", ctx)
        self.assertIn("Check Codex hook schema", ctx)
        self.assertIn("8. Instructions:\n", ctx)
        self.assertIn("transcript: /tmp/codex.jsonl", ctx)
        self.assertIn(COMPACTION_FOOTER_LINE, ctx)
        self.assertTrue(ctx.endswith(COMPACTION_FRAME_END))
        self.assertNotIn("SECRET_SUMMARY_BODY", ctx)
        self.assertNotIn("SECRET_MAIL_BODY", ctx)
        self.assertLessEqual(len(ctx), CODEX_MAX_RESTORE_CHARS)

    def test_compact_caps_at_6000_chars_even_when_restore_max_chars_is_12000(self) -> None:
        instr_file = Path(self.tmp.name) / "instructions.txt"
        marker = "CODEX_INSTR_MUST_SURVIVE"
        instr_file.write_text(f"{marker}\n" + "rule line.\n" * 20, encoding="utf-8")
        (self.home / "config.toml").write_text(
            f'[compaction]\nrestore_max_chars = 12000\ninstructions = "{instr_file}"\n',
            encoding="utf-8",
        )
        for i in range(120):
            self.store.add_task(
                topic="core",
                title=f"Bulk task {i:03d} " + "t" * 60,
                owner="Mars",
                assigner="Venus",
            )
        rc, out = self._run_hook_cli("compact", {"session_id": "sess-x1", "source": "compact"})
        self.assertEqual(rc, 0)
        ctx = json.loads(out)["hookSpecificOutput"]["additionalContext"]
        self.assertLessEqual(len(ctx), CODEX_MAX_RESTORE_CHARS)
        self.assertEqual(CODEX_MAX_RESTORE_CHARS, 6_000)
        # Store sections are cut first so instructions stay whole.
        self.assertIn(marker, ctx)
        self.assertIn("...(truncated)", ctx)
        self.assertIn(COMPACTION_FOOTER_LINE, ctx)
        self.assertTrue(ctx.endswith(COMPACTION_FRAME_END))

    def test_compact_cuts_instructions_last_when_instructions_exceed_6000(self) -> None:
        instr_file = Path(self.tmp.name) / "huge-instructions.txt"
        lines = [f"Instruction line {i:03d}: keep this concise." for i in range(300)]
        instr_file.write_text("\n".join(lines), encoding="utf-8")
        (self.home / "config.toml").write_text(
            f'[compaction.codex]\nrestore_max_chars = 12000\ninstructions = "{instr_file}"\n',
            encoding="utf-8",
        )
        self.store.add_task(
            topic="core",
            title="StoreTaskShouldBeDroppedWhenInstructionsOverflow",
            owner="Mars",
            assigner="Venus",
        )
        rc, out = self._run_hook_cli("compact", {"session_id": "sess-x1", "source": "compact"})
        self.assertEqual(rc, 0)
        ctx = json.loads(out)["hookSpecificOutput"]["additionalContext"]
        self.assertLessEqual(len(ctx), CODEX_MAX_RESTORE_CHARS)
        self.assertNotIn("StoreTaskShouldBeDroppedWhenInstructionsOverflow", ctx)
        self.assertIn("Instruction line 000:", ctx)
        self.assertIn("...(truncated)", ctx)
        self.assertIn(COMPACTION_FOOTER_LINE, ctx)
        self.assertTrue(ctx.endswith(COMPACTION_FRAME_END))

    def test_compact_unjoined_disabled_and_kill_switch(self) -> None:
        self.assertIsNone(evaluate_compact("codex", {"session_id": "unknown"}, self.cfg))
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_compact("codex", {"session_id": "sess-x1"}, self.cfg))
        with mock.patch.dict(os.environ, {"DASTEAM_COMPACTION_HOOK": "0"}):
            self.assertIsNone(evaluate_compact("codex", {"session_id": "sess-x1"}, self.cfg))

        (self.home / "config.toml").write_text("[compaction.codex]\nrestore = false\n", encoding="utf-8")
        rc, out = self._run_hook_cli("compact", {"session_id": "sess-x1", "source": "compact"})
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")

    def test_precompact_codex_is_rejected_by_parser(self) -> None:
        parser = dasteam_cli.build_parser()
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as ctx:
            parser.parse_args(["hook", "precompact", "codex"])
        self.assertEqual(ctx.exception.code, 64)

    def test_postcompact_records_codex_event_and_respects_record_flag(self) -> None:
        rc, out = self._run_hook_cli(
            "postcompact",
            {
                "session_id": "sess-x1",
                "trigger": "manual",
                "compact_summary": "C" * 800,
                "tokens_before": 98000,
                "tokens_after": 9500,
                "restore_size": 1200,
            },
        )
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")

        rows = self.store.list_compactions(member="Mars")
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["cli"], "codex")
        self.assertEqual(r["trigger"], "manual")
        self.assertEqual(r["summary_size"], 800)
        self.assertEqual(r["restore_size"], 1200)
        self.assertEqual(r["tokens_before"], 98000)
        self.assertEqual(r["tokens_after"], 9500)
        self.assertEqual(r["session_id"], "sess-x1")
        self.assertEqual(r["metadata"], {"source": "post-compact"})

        ev = evaluate_postcompact("codex", {"session_id": "sess-x1", "trigger": "auto"}, self.cfg)
        self.assertIsNotNone(ev)
        self.assertEqual(ev["cli"], "codex")
        self.assertEqual(ev["trigger"], "automatic")

        (self.home / "config.toml").write_text("[compaction.codex]\nrecord = false\n", encoding="utf-8")
        rc, out = self._run_hook_cli("postcompact", {"session_id": "sess-x1", "trigger": "manual"})
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertEqual(len(self.store.list_compactions(member="Mars")), 2)

        self.assertIsNone(evaluate_postcompact("codex", {"session_id": "unknown"}, self.cfg))

    def test_fail_open_on_bad_json_errors_and_timeout(self) -> None:
        for event in ("compact", "postcompact"):
            rc, out = self._run_hook_cli(event, "{not json")
            self.assertEqual(rc, 0)
            self.assertEqual(out, "")

        with mock.patch("dasteam.adapters.compaction_hook.open_store_fast", side_effect=RuntimeError("boom")):
            for event in ("compact", "postcompact"):
                rc, out = self._run_hook_cli(event, {"session_id": "sess-x1"})
                self.assertEqual(rc, 0)
                self.assertEqual(out, "")

        def _hang(*_args: object, **_kwargs: object) -> None:
            time.sleep(3.0)

        t0 = time.monotonic()
        with mock.patch("dasteam.adapters.compaction_hook.evaluate_compact", side_effect=_hang):
            rc, out = self._run_hook_cli("compact", {"session_id": "sess-x1"})
        elapsed = time.monotonic() - t0
        self.assertEqual(rc, 0)
        self.assertEqual(out, "")
        self.assertLess(elapsed, 2.8)


class CompactionCodexSubagentTests(unittest.TestCase):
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
            session_id="sess-mars",
            agent="Mars",
            topics=["core"],
            cli="codex",
            role="manager",
            status="leading",
        )
        self.store.join_session(
            session_id="codex-agent-1",
            agent="Mars.helper",
            topics=["core"],
            cli="codex",
            role="developer",
            status="fixing parser",
        )

    def test_compact_and_postcompact_resolve_codex_subagent_and_reject_unknown(self) -> None:
        self.store.add_task(topic="core", title="PARENT_ONLY_TASK", owner="Mars", assigner="Mars")
        sub_task = self.store.add_task(
            topic="core",
            title="Codex sub-task",
            owner="Mars.helper",
            assigner="Mars",
            brief={"goal": "Verify fix.", "done": "Green.", "cap": "20m"},
        )
        ev = evaluate_postcompact(
            "codex",
            {"session_id": "sess-mars", "agent_id": "codex-agent-1", "agent_type": "worker", "trigger": "auto"},
            self.cfg,
        )
        self.assertIsNotNone(ev)
        res = evaluate_compact(
            "codex",
            {"session_id": "sess-mars", "agent_id": "codex-agent-1", "agent_type": "worker"},
            self.cfg,
        )
        self.assertIsNotNone(res)
        ctx = res["hookSpecificOutput"]["additionalContext"]
        self.assertIn("1. You: Mars.helper (sub-agent of Mars,", ctx)
        self.assertIn("msg wait --as Mars.helper", ctx)
        self.assertIn(f"#{sub_task['id']}", ctx)
        self.assertNotIn("PARENT_ONLY_TASK", ctx)

        self.assertEqual(self.store.list_compactions(member="Mars"), [])
        self.assertEqual(len(self.store.list_compactions(member="Mars.helper")), 1)

        # Unknown agent_id never falls back to parent.
        self.assertIsNone(
            evaluate_compact("codex", {"session_id": "sess-mars", "agent_id": "no-such-agent"}, self.cfg)
        )
        self.assertIsNone(
            evaluate_postcompact("codex", {"session_id": "sess-mars", "agent_id": "no-such-agent"}, self.cfg)
        )
        self.assertEqual(self.store.list_compactions(member="Mars"), [])

    def _run_msg_cli(self, argv: list[str], *, env_extra: dict[str, str] | None = None) -> tuple[int, str]:
        buf = io.StringIO()
        patch_env = env_extra or {}
        with mock.patch.dict(os.environ, patch_env), contextlib.redirect_stdout(buf):
            rc = msg_cli.run_cli(["--home", str(self.home), *argv])
        return rc, buf.getvalue()

    def test_postcompact_marks_pending_restore_for_subagent_only(self) -> None:
        sub_ev = evaluate_postcompact(
            "codex",
            {"session_id": "codex-agent-1", "trigger": "auto"},
            self.cfg,
        )
        self.assertIsNotNone(sub_ev)
        self.assertTrue(sub_ev["metadata"].get("pending_restore"))

        main_ev = evaluate_postcompact(
            "codex",
            {"session_id": "sess-mars", "trigger": "auto"},
            self.cfg,
        )
        self.assertIsNotNone(main_ev)
        self.assertNotIn("pending_restore", main_ev["metadata"] or {})

    def test_next_msg_command_prints_restore_once_and_records_metrics(self) -> None:
        sub_task = self.store.add_task(
            topic="core",
            title="Subagent task title",
            owner="Mars.helper",
            assigner="Mars",
            brief={"goal": "Finish fix.", "done": "Green.", "cap": "30m"},
        )
        ev = evaluate_postcompact("codex", {"session_id": "codex-agent-1", "trigger": "auto"}, self.cfg)
        self.assertIsNotNone(ev)
        self.assertTrue(ev["metadata"].get("pending_restore"))

        # `--json` must not be corrupted and must leave the pending mark intact.
        rc_j, out_j = self._run_msg_cli(["check", "--as", "Mars.helper", "--json"])
        self.assertEqual(rc_j, 0)
        json.loads(out_j)  # valid JSON
        self.assertNotIn(COMPACTION_FRAME_START, out_j)

        # First text `msg` command prints the standing-context block ahead of its own output.
        rc1, out1 = self._run_msg_cli(["check", "--as", "Mars.helper"])
        self.assertEqual(rc1, 0)
        self.assertTrue(out1.startswith(COMPACTION_FRAME_START))
        self.assertIn("1. You: Mars.helper (sub-agent of Mars,", out1)
        self.assertIn(f"#{sub_task['id']}", out1)
        self.assertIn(COMPACTION_FRAME_END, out1)
        frame_end_pos = out1.index(COMPACTION_FRAME_END)
        self.assertGreater(len(out1[frame_end_pos + len(COMPACTION_FRAME_END):].strip()), 0)

        # The compaction row itself now records restore_size and restore_elapsed_ms, mark cleared.
        rows = self.store.list_compactions(member="Mars.helper")
        self.assertEqual(len(rows), 1)
        self.assertIsInstance(rows[0]["restore_size"], int)
        self.assertGreater(rows[0]["restore_size"], 0)
        self.assertIsInstance(rows[0]["metadata"]["restore_elapsed_ms"], int)
        self.assertFalse(rows[0]["metadata"]["restore_timed_out"])
        self.assertNotIn("pending_restore", rows[0]["metadata"])

        # Second `msg` command prints NO standing-context block (byte-identical to baseline).
        rc2, out2 = self._run_msg_cli(["check", "--as", "Mars.helper"])
        self.assertEqual(rc2, 0)
        self.assertNotIn(COMPACTION_FRAME_START, out2)

    def test_first_msg_brief_also_delivers_pending_restore(self) -> None:
        sub_task = self.store.add_task(
            topic="core",
            title="Subagent brief task",
            owner="Mars.helper",
            assigner="Mars",
            brief={"goal": "Check brief.", "done": "Verified.", "cap": "15m"},
        )
        evaluate_postcompact("codex", {"session_id": "codex-agent-1", "trigger": "auto"}, self.cfg)
        rc, out = self._run_msg_cli(
            ["brief", str(sub_task["id"])],
            env_extra={
                "GROK_SESSION_ID": "",
                "CLAUDE_CODE_SESSION_ID": "",
                "ANTIGRAVITY_CONVERSATION_ID": "",
                "DASTEAM_AS": "",
                "DASTEAM_SESSION_ID": "",
                "CODEX_SESSION_ID": "codex-agent-1",
            },
        )
        self.assertEqual(rc, 0)
        self.assertTrue(out.startswith(COMPACTION_FRAME_START))
        self.assertIn(f"# Mars.helper: task #{sub_task['id']}", out)
        # Second brief has no frame.
        rc2, out2 = self._run_msg_cli(
            ["brief", str(sub_task["id"])],
            env_extra={
                "GROK_SESSION_ID": "",
                "CLAUDE_CODE_SESSION_ID": "",
                "ANTIGRAVITY_CONVERSATION_ID": "",
                "DASTEAM_AS": "",
                "DASTEAM_SESSION_ID": "",
                "CODEX_SESSION_ID": "codex-agent-1",
            },
        )
        self.assertEqual(rc2, 0)
        self.assertNotIn(COMPACTION_FRAME_START, out2)

    def test_session_start_restore_clears_pending_mark_no_double_delivery(self) -> None:
        ev = evaluate_postcompact("codex", {"session_id": "codex-agent-1", "trigger": "auto"}, self.cfg)
        self.assertTrue(ev["metadata"].get("pending_restore"))

        # SessionStart(compact) runs and restores the session -> clears pending_restore.
        res = evaluate_compact("codex", {"session_id": "codex-agent-1"}, self.cfg)
        self.assertIsNotNone(res)
        self.assertIn(COMPACTION_FRAME_START, res["hookSpecificOutput"]["additionalContext"])

        rows = self.store.list_compactions(member="Mars.helper")
        self.assertEqual(len(rows), 1)
        self.assertNotIn("pending_restore", rows[0]["metadata"])

        # Subsequent `msg` command must NOT print the standing-context block again.
        rc, out = self._run_msg_cli(["check", "--as", "Mars.helper"])
        self.assertEqual(rc, 0)
        self.assertNotIn(COMPACTION_FRAME_START, out)

    def test_msg_without_pending_mark_is_byte_identical(self) -> None:
        rc1, out1 = self._run_msg_cli(["check", "--as", "Mars.helper"])
        rc2, out2 = self._run_msg_cli(["check", "--as", "Mars.helper"])
        self.assertEqual(rc1, 0)
        self.assertEqual(rc2, 0)
        self.assertEqual(out1, out2)
        self.assertNotIn(COMPACTION_FRAME_START, out1)

    def test_evaluate_compact_trace_is_metadata_only(self) -> None:
        secret_sid = "SECRET_SESSION_ID_XYZ"
        secret_agent = "SECRET_AGENT_ID_ABC"
        secret_body = "SECRET_BODY_DO_NOT_LEAK"

        # Case 1: agent_type without agent_id -> no_lookup_sid
        self.assertIsNone(
            evaluate_compact(
                "codex",
                {"session_id": secret_sid, "agent_type": "worker", "summary": secret_body},
                self.cfg,
            )
        )
        # Case 2: unknown agent_id -> session_not_found
        self.assertIsNone(
            evaluate_compact(
                "codex",
                {"session_id": secret_sid, "agent_id": secret_agent, "summary": secret_body},
                self.cfg,
            )
        )

        trace_path = _compact_trace_path(self.cfg)
        self.assertTrue(trace_path.is_file())
        raw = trace_path.read_text(encoding="utf-8")
        self.assertNotIn(secret_sid, raw)
        self.assertNotIn(secret_agent, raw)
        self.assertNotIn(secret_body, raw)
        records = [json.loads(line) for line in raw.splitlines() if line.strip()]
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["reason"], "no_lookup_sid")
        self.assertTrue(records[0]["has_sid"])
        self.assertFalse(records[0]["has_agent_id"])
        self.assertTrue(records[0]["has_agent_type"])
        self.assertFalse(records[0]["has_session"])
        self.assertEqual(records[0]["payload_keys"], ["agent_type", "session_id", "summary"])

        self.assertEqual(records[1]["reason"], "session_not_found")
        self.assertTrue(records[1]["has_sid"])
        self.assertTrue(records[1]["has_agent_id"])
        self.assertFalse(records[1]["has_agent_type"])
        self.assertFalse(records[1]["has_session"])


class CompactionCodexInstallTests(unittest.TestCase):
    def test_install_idempotent_preserves_symlink_no_precompact_no_auto_trust(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            fake_home = Path(td) / "home"
            shared_dir = Path(td) / "shared"
            fake_home.mkdir()
            shared_dir.mkdir()
            codex_dir = fake_home / ".codex"
            codex_dir.mkdir()
            real_hooks = shared_dir / "hooks.json"
            real_hooks.write_text(json.dumps({"keep": True}), encoding="utf-8")
            hooks_link = codex_dir / "hooks.json"
            hooks_link.symlink_to(real_hooks)

            actions = install_cli_integrations(["codex"], home_dir=fake_home)
            self.assertTrue(hooks_link.is_symlink())
            self.assertEqual(hooks_link.resolve(), real_hooks.resolve())

            data = json.loads(real_hooks.read_text(encoding="utf-8"))
            self.assertTrue(data["keep"])
            hooks = data["hooks"]
            self.assertNotIn("PreCompact", hooks)

            for key, event, matcher in (
                ("SessionStart", "compact", "compact"),
                ("PostCompact", "postcompact", None),
            ):
                entries = hooks[key]
                self.assertEqual(len(entries), 1)
                if matcher is not None:
                    self.assertEqual(entries[0]["matcher"], matcher)
                else:
                    self.assertNotIn("matcher", entries[0])
                self.assertTrue(entries[0]["hooks"][0]["command"].endswith(f"hook {event} codex"))

            # No auto-trust: config.toml is not created and notice tells the user to trust hooks.
            self.assertFalse((codex_dir / "config.toml").exists())
            self.assertTrue(any("dasteam hook trust codex" in a for a in actions))

            # Idempotent on re-run.
            actions2 = install_cli_integrations(["codex"], home_dir=fake_home)
            self.assertTrue(any("SessionStart hook unchanged" in a for a in actions2))
            self.assertTrue(any("PostCompact hook unchanged" in a for a in actions2))
            data2 = json.loads(real_hooks.read_text(encoding="utf-8"))
            self.assertNotIn("PreCompact", data2["hooks"])
            for key in ("SessionStart", "PostCompact"):
                self.assertEqual(len(data2["hooks"][key]), 1)


if __name__ == "__main__":
    unittest.main()
