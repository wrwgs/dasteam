# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for Compaction Step 1: [compaction] config, store events, dasteam compactions, msg resume."""

from __future__ import annotations

import contextlib
import io
import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from dasteam import cli as dasteam_cli
from dasteam.compaction import (
    COMPACTION_FOOTER_LINE,
    COMPACTION_FRAME_END,
    COMPACTION_FRAME_START,
    DEFAULT_INSTRUCTIONS_TEXT,
    DEFAULT_SUMMARY_INSTRUCTIONS_TEXT,
    build_restore_block,
    open_store_fast,
    resolve_instructions,
)
from dasteam.config import DEFAULT_RESTORE_PARTS, load_config
from dasteam.daemon.server import ALLOWED_RPC_METHODS
from dasteam.msg import cli as msg_cli
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore, SCHEMA_VERSION
from dasteam.util import UsageError, host_name


class CompactionConfigTests(unittest.TestCase):
    def test_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=td)
            c = cfg.compaction
            self.assertTrue(c.restore)
            self.assertEqual(c.restore_parts, list(DEFAULT_RESTORE_PARTS))
            self.assertEqual(c.restore_parts[-1], "instructions")
            self.assertEqual(c.restore_max_chars, 12000)
            self.assertEqual(c.instructions, "default")
            self.assertEqual(c.summary_instructions, "default")
            self.assertTrue(c.record)
            self.assertTrue(c.notice)
            self.assertEqual(c.ignored, {})
            self.assertEqual(c.notes, [])

    def test_per_cli_overrides_and_unknown_keys(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            toml = (
                "[compaction]\n"
                'restore_parts = ["listener", "tasks", "bogus_part", "instructions"]\n'
                "restore_max_chars = 4500\n"
                'instructions = "/tmp/base.txt"\n'
                'summary_instructions = "off"\n'
                "record = true\n"
                "notice = false\n"
                "legacy_switch = 123\n"
                "\n"
                "[compaction.agy]\n"
                "restore = false\n"
                "restore_max_chars = 3000\n"
                "old_agy_key = true\n"
            )
            (Path(td) / "config.toml").write_text(toml, encoding="utf-8")
            cfg = load_config(home=td)
            c = cfg.compaction
            self.assertEqual(c.restore_parts, ["you", "tasks", "instructions"])
            self.assertEqual(c.restore_max_chars, 4500)
            self.assertEqual(c.instructions, "/tmp/base.txt")
            self.assertEqual(c.summary_instructions, "off")
            self.assertFalse(c.notice)
            self.assertIn("legacy_switch", c.ignored)
            self.assertIn("compaction.agy.old_agy_key", c.ignored)
            self.assertTrue(any("bogus_part" in n for n in c.notes))

            agy = c.for_cli("AGY")
            self.assertFalse(agy.restore)
            self.assertEqual(agy.restore_max_chars, 3000)
            self.assertEqual(agy.instructions, "/tmp/base.txt")

            claude = c.for_cli("claude")
            self.assertTrue(claude.restore)
            self.assertEqual(claude.restore_max_chars, 4500)

    def test_invalid_values_raise(self) -> None:
        bad_configs = [
            "[compaction]\nrestore = 'yes'\n",
            "[compaction]\nrestore_max_chars = -1\n",
            "[compaction]\nrestore_max_chars = true\n",
            "[compaction]\nrestore_parts = 'tasks'\n",
            "[compaction]\ninstructions = ''\n",
            "[compaction]\nsummary_instructions = 42\n",
        ]
        for body in bad_configs:
            with tempfile.TemporaryDirectory() as td:
                (Path(td) / "config.toml").write_text(body, encoding="utf-8")
                with self.assertRaises(ValueError):
                    load_config(home=td)


class CompactionInstructionsTests(unittest.TestCase):
    def test_default_off_and_override_files(self) -> None:
        self.assertEqual(
            resolve_instructions("off", default_text=DEFAULT_INSTRUCTIONS_TEXT, name="Saturn"),
            "",
        )
        self.assertIn(
            "Re-arm your listener",
            resolve_instructions("default", default_text=DEFAULT_INSTRUCTIONS_TEXT),
        )
        self.assertIn(
            "under 8,000 characters",
            resolve_instructions("default", default_text=DEFAULT_SUMMARY_INSTRUCTIONS_TEXT),
        )

        with tempfile.TemporaryDirectory() as td:
            base = Path(td) / "instr.txt"
            role_file = Path(f"{base}.developer")
            name_file = Path(f"{base}.Saturn")
            base.write_text("base {name} {role} {team} {cli} {host} {keep}", encoding="utf-8")
            self.assertEqual(
                resolve_instructions(
                    str(base),
                    default_text="",
                    name="Venus",
                    role="reviewer",
                    team="core",
                    cli="claude",
                    host="allegro",
                ),
                "base Venus reviewer core claude allegro {keep}",
            )
            role_file.write_text("role {role} for {name}", encoding="utf-8")
            self.assertEqual(
                resolve_instructions(str(base), default_text="", name="Mars", role="developer"),
                "role developer for Mars",
            )
            name_file.write_text("named {name} on {cli}", encoding="utf-8")
            self.assertEqual(
                resolve_instructions(str(base), default_text="", name="Saturn", role="developer", cli="codex"),
                "named Saturn on codex",
            )
            self.assertEqual(
                resolve_instructions(str(Path(td) / "missing.txt"), default_text="ignored"),
                "",
            )


class CompactionStoreAndCliTests(unittest.TestCase):
    def _make_store(self, td: str) -> LocalStore:
        cfg = load_config(home=td)
        return LocalStore(cfg)

    def test_rpc_allowlist_and_schema_version(self) -> None:
        self.assertIn("record_compaction", ALLOWED_RPC_METHODS)
        self.assertIn("list_compactions", ALLOWED_RPC_METHODS)
        self.assertGreaterEqual(SCHEMA_VERSION, 59)

    def test_migration_from_58_creates_compactions_table(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = self._make_store(td)
            store.close()
            db_path = Path(td) / "state.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute("DROP TABLE compactions")
            conn.execute("PRAGMA user_version = 58")
            conn.commit()
            conn.close()

            reopened = self._make_store(td)
            try:
                self.assertEqual(reopened.list_compactions(), [])
                ev = reopened.record_compaction(member="Saturn", cli="claude", trigger="automatic")
                self.assertEqual(ev["trigger"], "automatic")
            finally:
                reopened.close()

    def test_record_list_validation_and_dasteam_compactions_cli(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = self._make_store(td)
            try:
                e1 = store.record_compaction(
                    member="Saturn",
                    cli="claude",
                    trigger="automatic",
                    summary_size=7400,
                    restore_size=1200,
                    tokens_before=180000,
                    tokens_after=12000,
                    session_id="sess-1",
                    step_index=42,
                    metadata={"source": "post-compact"},
                )
                e2 = store.record_compaction(
                    member="Venus",
                    cli="codex",
                    trigger="manual",
                )
                self.assertEqual(e1["metadata"], {"source": "post-compact"})
                self.assertIsNone(e2["summary_size"])
                self.assertEqual([r["id"] for r in store.list_compactions()], [e2["id"], e1["id"]])
                self.assertEqual(len(store.list_compactions(member="saturn")), 1)
                self.assertEqual(len(store.list_compactions(cli="codex")), 1)
                with self.assertRaises(UsageError):
                    store.record_compaction(member="Saturn", cli="claude", trigger="bogus")
                with self.assertRaises(UsageError):
                    store.record_compaction(member="Saturn", cli="claude", trigger="manual", summary_size=-5)
            finally:
                store.close()

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = dasteam_cli.run_cli(["--home", td, "compactions", "--member", "Saturn"])
            self.assertEqual(rc, 0)
            out = buf.getvalue()
            self.assertIn("Saturn [claude/automatic]", out)
            self.assertIn("sum=7400", out)
            self.assertIn("res=1200", out)
            self.assertIn("tok=180000->12000", out)

            buf_json = io.StringIO()
            with contextlib.redirect_stdout(buf_json):
                rc = dasteam_cli.run_cli(["--home", td, "--json", "compactions", "--cli", "codex"])
            self.assertEqual(rc, 0)
            rows = json.loads(buf_json.getvalue())
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["member_disp"], "Venus")

            buf_empty = io.StringIO()
            with contextlib.redirect_stdout(buf_empty):
                rc = dasteam_cli.run_cli(["--home", td, "compactions", "--member", "Nobody"])
            self.assertEqual(rc, 0)
            self.assertIn("(no compactions recorded)", buf_empty.getvalue())


class CompactionRestoreBlockTests(unittest.TestCase):
    def _setup_member(self, td: str):
        cfg_path = Path(td) / "config.toml"
        if not cfg_path.exists():
            cfg_path.write_text('[web]\nas = "Owner"\n', encoding="utf-8")
        cfg = load_config(home=td)
        store = LocalStore(cfg)
        store.create_topic("core")
        store.join_session(
            session_id="sess-saturn",
            agent="Saturn",
            topics=["core"],
            cli="claude",
            role="developer",
            status="working on compaction step 1",
        )
        store.join_session(
            session_id="sess-sub",
            agent="Saturn.helper",
            topics=["core"],
            cli="claude",
            role="member",
        )
        store.join_session(
            session_id="sess-venus",
            agent="Venus",
            topics=["core"],
            cli="claude",
            role="architect",
        )
        return cfg, store

    def test_unjoined_and_disabled_return_empty(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg, store = self._setup_member(td)
            try:
                self.assertEqual(build_restore_block(store, cfg, session_id="unknown-session"), "")
                (Path(td) / "config.toml").write_text(
                    "[compaction.claude]\nrestore = false\n", encoding="utf-8"
                )
                cfg2 = load_config(home=td)
                self.assertEqual(build_restore_block(store, cfg2, session_id="sess-saturn"), "")
            finally:
                store.close()

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = msg_cli.run_cli(["--home", td, "resume", "--after-compaction", "--session", "sess-saturn"])
            self.assertEqual(rc, 0)
            self.assertEqual(buf.getvalue(), "")

    def test_all_sections_no_bodies_ever_leaked(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg, store = self._setup_member(td)
            try:
                t_own = store.add_task(
                    topic="core",
                    title="Implement Step 1",
                    owner="Saturn",
                    assigner="Venus",
                    summary="SECRET_TASK_SUMMARY_NEVER_SHOW",
                    brief={"goal": "SECRET_BRIEF_GOAL_NEVER_SHOW"},
                )
                t_sub = store.add_task(
                    topic="core",
                    title="Write unit tests",
                    owner="Saturn.helper",
                    assigner="Saturn",
                )
                store.send_message(
                    topic="core",
                    sender="Venus",
                    to=["Saturn"],
                    kind="request",
                    subject="Review design update",
                    body="SECRET_REQUEST_BODY_NEVER_SHOW",
                    task_id=t_own["id"],
                )
                q = store.ask_owner(
                    topic="core",
                    sender="Saturn",
                    subject="Ship compaction v1?",
                    text="SECRET_OWNER_QUESTION_BODY_NEVER_SHOW",
                    options=["yes", "no"],
                )
                store.add_github_watch(kind="pr", repo="org/repo", number=555, agent="Saturn", topic="core")
                store.add_github_watch(kind="run", repo="org/repo", number=999, agent="Saturn", topic="core")

                block = build_restore_block(
                    store,
                    cfg,
                    session_id="sess-saturn",
                    transcript_path="/tmp/tx.jsonl",
                )
                self.assertTrue(block.startswith(COMPACTION_FRAME_START))
                self.assertIn("1. You: Saturn (role=developer, team=core,", block)
                self.assertIn("your context was compacted", block.lower())
                self.assertIn("Listener: NOT armed.", block)
                self.assertIn(f"#{t_own['id']} [assigned] Implement Step 1", block)
                self.assertIn(f"#{t_sub['id']} [assigned] (Saturn.helper) Write unit tests", block)
                self.assertIn("Review design update", block)
                self.assertIn(f"question #{q['id']} [waiting_owner] Ship compaction v1?", block)
                self.assertIn("pr org/repo#555", block)
                self.assertIn("run org/repo#999", block)
                self.assertIn("Last status: working on compaction step 1", block)
                self.assertIn("8. Instructions:\n", block)
                self.assertIn("msg digest", block)
                self.assertIn("msg thread <id>", block)
                self.assertIn("transcript: /tmp/tx.jsonl", block)
                self.assertIn(COMPACTION_FOOTER_LINE, block)
                self.assertTrue(block.endswith(COMPACTION_FRAME_END))

                for secret in (
                    "SECRET_REQUEST_BODY_NEVER_SHOW",
                    "SECRET_OWNER_QUESTION_BODY_NEVER_SHOW",
                    "SECRET_TASK_SUMMARY_NEVER_SHOW",
                    "SECRET_BRIEF_GOAL_NEVER_SHOW",
                ):
                    self.assertNotIn(secret, block)

                # Armed listener path
                store.register_listener(
                    listener_id="lst-1",
                    session_id="sess-saturn",
                    agent="Saturn",
                    topics=["core"],
                    host=host_name(),
                    pid=os.getpid(),
                )
                armed_block = build_restore_block(store, cfg, session_id="sess-saturn")
                self.assertIn("Listener: armed", armed_block)
            finally:
                store.close()

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = msg_cli.run_cli(["--home", td, "resume", "--after-compaction", "--session", "sess-saturn"])
            self.assertEqual(rc, 0)
            self.assertIn("1. You: Saturn", buf.getvalue())

    def test_truncation_keeps_instructions_whole_then_cuts_last(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            instr_file = Path(td) / "instr.txt"
            instr_text = "STANDING_RULE_KEEP_ME_WHOLE_FOR_{name}"
            instr_file.write_text(instr_text, encoding="utf-8")
            (Path(td) / "config.toml").write_text(
                f'[compaction]\ninstructions = "{instr_file}"\nrestore_max_chars = 900\n',
                encoding="utf-8",
            )
            cfg, store = self._setup_member(td)
            try:
                for i in range(25):
                    store.add_task(
                        topic="core",
                        title=f"Long task title number {i} with extra padding words",
                        owner="Saturn",
                        assigner="Venus",
                    )
                block = build_restore_block(store, cfg, session_id="sess-saturn")
                self.assertLessEqual(len(block), 900)
                self.assertIn("STANDING_RULE_KEEP_ME_WHOLE_FOR_Saturn", block)
                self.assertIn(COMPACTION_FOOTER_LINE, block)
                self.assertTrue(block.endswith(COMPACTION_FRAME_END))

                # Huge instructions exceeding cap: store dropped, instructions cut last.
                huge_instr = Path(td) / "huge.txt"
                huge_instr.write_text("\n".join(f"line {i} " + "x" * 60 for i in range(200)), encoding="utf-8")
                (Path(td) / "config.toml").write_text(
                    f'[compaction]\ninstructions = "{huge_instr}"\nrestore_max_chars = 6000\n',
                    encoding="utf-8",
                )
                cfg_huge = load_config(home=td)
                cut_block = build_restore_block(store, cfg_huge, session_id="sess-saturn", max_chars=1100)
                self.assertLessEqual(len(cut_block), 1100)
                self.assertIn("8. Instructions:\nline 0", cut_block)
                self.assertNotIn("Open tasks:", cut_block)
                self.assertIn(COMPACTION_FOOTER_LINE, cut_block)
                self.assertTrue(cut_block.endswith(COMPACTION_FRAME_END))
            finally:
                store.close()

    def test_fail_open_and_remote_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = load_config(home=td, url="http://127.0.0.1:9")
            store = open_store_fast(cfg, timeout_s=0.4)
            self.assertIsInstance(store, RemoteStore)
            self.assertEqual(store.rpc_timeout_s, 0.4)
            self.assertEqual(build_restore_block(store, cfg, session_id="sess-x"), "")

            with mock.patch("dasteam.msg.cli.open_store_fast", side_effect=RuntimeError("boom")):
                buf = io.StringIO()
                with contextlib.redirect_stdout(buf):
                    rc = msg_cli.run_cli(["--home", td, "resume", "--after-compaction", "--session", "sess-x"])
                self.assertEqual(rc, 0)
                self.assertEqual(buf.getvalue(), "")

    def test_compact_and_postcompact_pair_in_either_order_without_shifting(self) -> None:
        from dasteam.store.compactions import COMPACTION_PAIR_WINDOW_S

        with tempfile.TemporaryDirectory() as td:
            store = self._setup_member(td)[1]
            try:
                # 1. Stale orphaned post-compact row (e.g. from when restore was off)
                with mock.patch("dasteam.store.compactions.now_ts", return_value=1000.0):
                    stale = store.record_compaction(
                        member="Saturn",
                        cli="claude",
                        trigger="automatic",
                        summary_size=9000,
                        session_id="sess-race",
                        metadata={"source": "post-compact"},
                    )

                # 2. Claude order: SessionStart(compact) BEFORE PostCompact, after window expired
                t1 = 1000.0 + COMPACTION_PAIR_WINDOW_S + 10.0
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t1):
                    ch1 = store.update_compaction_restore(
                        session_id="sess-race",
                        restore_size=2100,
                        elapsed_ms=35,
                        timed_out=False,
                        member="Saturn",
                        cli="claude",
                        trigger="automatic",
                    )
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t1 + 0.2):
                    pc1 = store.record_compaction(
                        member="Saturn",
                        cli="claude",
                        trigger="automatic",
                        summary_size=11000,
                        session_id="sess-race",
                        metadata={"source": "post-compact"},
                    )

                self.assertIsNotNone(ch1)
                self.assertNotEqual(ch1["id"], stale["id"])
                self.assertEqual(pc1["id"], ch1["id"])
                self.assertEqual(pc1["summary_size"], 11000)
                self.assertEqual(pc1["restore_size"], 2100)
                self.assertEqual(pc1["metadata"]["restore_elapsed_ms"], 35)
                self.assertFalse(pc1["metadata"]["restore_timed_out"])
                self.assertEqual(pc1["metadata"]["source"], "post-compact")

                # 3. Second Claude-order compaction (later) -> distinct complete row
                t2 = t1 + COMPACTION_PAIR_WINDOW_S + 20.0
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t2):
                    ch2 = store.update_compaction_restore(
                        session_id="sess-race",
                        restore_size=2200,
                        elapsed_ms=42,
                        timed_out=False,
                        member="Saturn",
                        cli="claude",
                        trigger="manual",
                    )
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t2 + 0.3):
                    pc2 = store.record_compaction(
                        member="Saturn",
                        cli="claude",
                        trigger="manual",
                        summary_size=12000,
                        session_id="sess-race",
                        metadata={"source": "post-compact"},
                    )
                self.assertNotEqual(ch2["id"], pc1["id"])
                self.assertEqual(pc2["id"], ch2["id"])
                self.assertEqual(pc2["summary_size"], 12000)
                self.assertEqual(pc2["restore_size"], 2200)
                self.assertEqual(pc2["trigger"], "manual")

                # 4. Codex order: PostCompact BEFORE SessionStart(compact)
                t3 = t2 + COMPACTION_PAIR_WINDOW_S + 30.0
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t3):
                    pc3 = store.record_compaction(
                        member="Saturn",
                        cli="codex",
                        trigger="automatic",
                        summary_size=8000,
                        session_id="sess-codex-order",
                        metadata={"source": "post-compact"},
                    )
                with mock.patch("dasteam.store.compactions.now_ts", return_value=t3 + 0.4):
                    ch3 = store.update_compaction_restore(
                        session_id="sess-codex-order",
                        restore_size=1800,
                        elapsed_ms=50,
                        timed_out=False,
                        member="Saturn",
                        cli="codex",
                        trigger="automatic",
                    )
                self.assertEqual(ch3["id"], pc3["id"])
                self.assertEqual(ch3["summary_size"], 8000)
                self.assertEqual(ch3["restore_size"], 1800)

                # Stale orphan stayed untouched with restore_size=None
                rows = store.list_compactions(limit=10)
                by_id = {r["id"]: r for r in rows}
                self.assertIsNone(by_id[stale["id"]]["restore_size"])
                self.assertEqual(len(rows), 4)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
