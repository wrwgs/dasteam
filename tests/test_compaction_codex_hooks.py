# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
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
    evaluate_compact,
    evaluate_postcompact,
)
from dasteam.adapters.install import install_cli_integrations
from dasteam.compaction import COMPACTION_FOOTER_LINE, COMPACTION_FRAME_END
from dasteam.config import load_config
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
