# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Task #10343 Stream D: agy PreInvocation compaction hook + install.py wiring."""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam import cli as dasteam_cli
from dasteam.adapters.compaction_hook import evaluate_compact, evaluate_postcompact
from dasteam.adapters.install import install_cli_integrations
from dasteam.compaction import COMPACTION_FOOTER_LINE, COMPACTION_FRAME_END
from dasteam.config import load_config
from dasteam.store.db import LocalStore


def _write_jsonl(path: Path, records: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


class CompactionAgyHooksTests(unittest.TestCase):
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
            session_id="conv-agy-1",
            agent="Saturn",
            topics=["core"],
            cli="agy",
            role="developer",
            status="implementing agy compaction hook",
        )
        self.logs_dir = Path(self.tmp.name) / "logs"
        self.transcript = self.logs_dir / "transcript.jsonl"
        self.transcript_full = self.logs_dir / "transcript_full.jsonl"

    def _run_hook_cli(self, payload: str | dict[str, object]) -> tuple[int, str]:
        raw = payload if isinstance(payload, str) else json.dumps(payload)
        buf = io.StringIO()
        with mock.patch("sys.stdin", io.StringIO(raw)), contextlib.redirect_stdout(buf):
            rc = dasteam_cli.run_cli(["--home", str(self.home), "hook", "compact", "agy"])
        return rc, buf.getvalue()

    def _pre_invocation(self, *, conv_id: str = "conv-agy-1", transcript_path: str | None = None) -> dict[str, object]:
        return {
            "hookEventName": "PreInvocation",
            "conversationId": conv_id,
            "initialNumSteps": 5,
            "invocationNum": 2,
            "transcriptPath": transcript_path if transcript_path is not None else str(self.transcript),
        }

    def test_no_checkpoint_emits_empty_obj_and_records_nothing(self) -> None:
        _write_jsonl(
            self.transcript,
            [
                {"type": "USER_INPUT", "step_index": 0, "content": "hello"},
                {"type": "MODEL", "step_index": 1, "content": "hi"},
            ],
        )
        rc, out = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out), {})
        self.assertEqual(self.store.list_compactions(member="Saturn"), [])

    def test_manual_checkpoint_injects_once_records_and_prefers_full_summary_len(self) -> None:
        task = self.store.add_task(
            topic="core",
            title="Wire agy compaction hook",
            owner="Saturn",
            assigner="Saturn",
            summary="SECRET_SUMMARY_BODY",
        )
        _write_jsonl(
            self.transcript,
            [
                {"type": "USER_INPUT", "step_index": 2, "content": "please run /compact now"},
                {
                    "type": "CHECKPOINT",
                    "step_index": 3,
                    "content": "trunc",
                    "input_tokens": 12000,
                    "cache_read_tokens": 8000,
                },
                {"type": "MODEL", "step_index": 4, "content": "done"},
            ],
        )
        _write_jsonl(
            self.transcript_full,
            [
                {"type": "USER_INPUT", "step_index": 2, "content": "please run /compact now"},
                {"type": "CHECKPOINT", "step_index": 3, "content": "S" * 1513},
            ],
        )
        rc, out = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc, 0)
        data = json.loads(out)
        steps = data["injectSteps"]
        self.assertEqual(len(steps), 1)
        block = steps[0]["systemMessage"]["systemMessage"]
        self.assertIn("1. You: Saturn (role=developer, team=core,", block)
        self.assertIn(f"#{task['id']} [assigned] Wire agy compaction hook", block)
        self.assertIn(COMPACTION_FOOTER_LINE, block)
        self.assertTrue(block.endswith(COMPACTION_FRAME_END))
        self.assertNotIn("SECRET_SUMMARY_BODY", block)

        rows = self.store.list_compactions(member="Saturn")
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["cli"], "agy")
        self.assertEqual(r["trigger"], "manual")
        self.assertEqual(r["summary_size"], 1513)
        self.assertEqual(r["restore_size"], len(block))
        self.assertEqual(r["tokens_before"], 20000)
        self.assertEqual(r["step_index"], 3)
        self.assertEqual(r["session_id"], "conv-agy-1")
        self.assertEqual(r["metadata"]["source"], "pre-invocation")
        self.assertFalse(r["metadata"]["restore_timed_out"])
        self.assertIsInstance(r["metadata"]["restore_elapsed_ms"], int)

        # Second PreInvocation with same CHECKPOINT step_index -> {} (no double inject/record)
        rc2, out2 = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc2, 0)
        self.assertEqual(json.loads(out2), {})
        self.assertEqual(len(self.store.list_compactions(member="Saturn")), 1)

    def test_automatic_checkpoint_and_second_newer_checkpoint(self) -> None:
        _write_jsonl(
            self.transcript,
            [
                {"type": "MODEL", "step_index": 2, "content": "working..."},
                {"type": "CHECKPOINT", "step_index": 3, "content": "A" * 2534},
            ],
        )
        rc1, out1 = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc1, 0)
        self.assertIn("injectSteps", json.loads(out1))

        # Same checkpoint -> idempotent no-op
        rc2, out2 = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc2, 0)
        self.assertEqual(json.loads(out2), {})

        # Newer checkpoint -> injects and records again once
        _write_jsonl(
            self.transcript,
            [
                {"type": "MODEL", "step_index": 2, "content": "working..."},
                {"type": "CHECKPOINT", "step_index": 3, "content": "A" * 2534},
                {"type": "USER_INPUT", "step_index": 7, "content": "/compact"},
                {"type": "CHECKPOINT", "step_index": 8, "content": "B" * 900},
            ],
        )
        rc3, out3 = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc3, 0)
        self.assertIn("injectSteps", json.loads(out3))

        rows = self.store.list_compactions(member="Saturn")
        self.assertEqual(len(rows), 2)
        # list_compactions returns newest first
        self.assertEqual(rows[0]["step_index"], 8)
        self.assertEqual(rows[0]["trigger"], "manual")
        self.assertEqual(rows[0]["summary_size"], 900)
        self.assertEqual(rows[1]["step_index"], 3)
        self.assertEqual(rows[1]["trigger"], "automatic")
        self.assertEqual(rows[1]["summary_size"], 2534)

    def test_restore_false_still_records_when_record_true(self) -> None:
        (self.home / "config.toml").write_text("[compaction.agy]\nrestore = false\nrecord = true\n", encoding="utf-8")
        _write_jsonl(
            self.transcript,
            [
                {"type": "USER_INPUT", "step_index": 1, "content": "/compact"},
                {"type": "CHECKPOINT", "step_index": 2, "content": "C" * 500},
            ],
        )
        rc, out = self._run_hook_cli(self._pre_invocation())
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(out), {})
        rows = self.store.list_compactions(member="Saturn")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["restore_size"], 0)
        self.assertEqual(rows[0]["summary_size"], 500)
        self.assertEqual(rows[0]["trigger"], "manual")

    def test_kill_switches_and_fail_open(self) -> None:
        _write_jsonl(
            self.transcript,
            [
                {"type": "USER_INPUT", "step_index": 1, "content": "/compact"},
                {"type": "CHECKPOINT", "step_index": 2, "content": "summary"},
            ],
        )
        with mock.patch.dict(os.environ, {"DASTEAM_STOP_HOOK": "off"}):
            self.assertIsNone(evaluate_compact("agy", self._pre_invocation(), self.cfg))
        with mock.patch.dict(os.environ, {"DASTEAM_COMPACTION_HOOK": "0"}):
            self.assertIsNone(evaluate_compact("agy", self._pre_invocation(), self.cfg))

        # Bad JSON / non-dict JSON / missing transcript / unjoined conversation
        for raw in ("{not json", "[]", json.dumps(self._pre_invocation(transcript_path="/nonexistent/t.jsonl"))):
            rc, out = self._run_hook_cli(raw)
            self.assertEqual(rc, 0)
            self.assertEqual(json.loads(out), {})
        self.assertIsNone(evaluate_compact("agy", self._pre_invocation(conv_id="unknown-conv"), self.cfg))
        # postcompact is not used for agy
        self.assertIsNone(evaluate_postcompact("agy", self._pre_invocation(), self.cfg))

    def test_install_agy_wires_preinvocation_idempotently_via_symlink(self) -> None:
        fake_home = Path(self.tmp.name) / "home"
        shared_dir = Path(self.tmp.name) / "shared"
        shared_dir.mkdir(parents=True)
        shared_hooks = shared_dir / "hooks.json"
        shared_hooks.write_text('{"other": {"Stop": []}}\n', encoding="utf-8")

        agy_cfg = fake_home / ".gemini" / "config" / "hooks.json"
        agy_cfg.parent.mkdir(parents=True)
        agy_cfg.symlink_to(shared_hooks)

        install_cli_integrations(["agy"], home_dir=fake_home)
        self.assertTrue(agy_cfg.is_symlink(), "symlink must be preserved")
        data = json.loads(shared_hooks.read_text(encoding="utf-8"))
        self.assertIn("other", data)
        pre_inv = data["dasteam-compaction"]["PreInvocation"]
        self.assertEqual(len(pre_inv), 1)
        self.assertTrue(pre_inv[0]["command"].endswith("hook compact agy"))

        # Second run is idempotent (no duplicates)
        install_cli_integrations(["agy"], home_dir=fake_home)
        data2 = json.loads(shared_hooks.read_text(encoding="utf-8"))
        self.assertEqual(len(data2["dasteam-compaction"]["PreInvocation"]), 1)


if __name__ == "__main__":
    unittest.main()
