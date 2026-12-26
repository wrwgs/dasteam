# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the Claude chat-view adapter seam, bridge transcript tailing, and page JS."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

from dasteam.adapters.chat import (
    CLAUDE_CHAT_ADAPTER,
    claude_find_transcript,
    claude_parse_record,
    get_chat_adapter,
)
from dasteam.managed.bridge import (
    Bridge,
    _parse_chat_lines,
    _read_transcript_slice,
    _update_pending_questions,
)

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class FakeWS:
    def __init__(self) -> None:
        self.messages: list[dict] = []
        self.ended = threading.Event()
        self._lock = threading.Lock()

    def send_text(self, text: str) -> None:
        with self._lock:
            self.messages.append(json.loads(text))

    def wait_for(self, pred, timeout: float = 2.0) -> list[dict]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                snap = list(self.messages)
            if pred(snap):
                return snap
            time.sleep(0.02)
        with self._lock:
            return list(self.messages)


class FakeTmux:
    pass


class FakeManaged:
    def __init__(self, member: dict | None) -> None:
        self._member = member
        self.tmux = FakeTmux()

    def member(self, name: str) -> dict:
        if self._member is None:
            raise KeyError(name)
        return self._member


class FakeStore:
    def __init__(self, session: dict | None) -> None:
        self._session = session

    def get_session(self, *, agent: str) -> dict | None:
        return self._session


class TestChatAdapterSeam(unittest.TestCase):
    def test_only_claude_registered(self) -> None:
        self.assertIs(get_chat_adapter("claude"), CLAUDE_CHAT_ADAPTER)
        self.assertIs(get_chat_adapter("CLAUDE"), CLAUDE_CHAT_ADAPTER)
        for cli in ("codex", "agy", "grok", "shell", "", None):
            self.assertIsNone(get_chat_adapter(cli), f"unexpected adapter for {cli!r}")

    def test_find_transcript_and_security_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "claude"
            proj = root / "projects" / "my-proj"
            proj.mkdir(parents=True)
            sess_file = proj / "abc-123.jsonl"
            sess_file.write_text('{"type":"user"}\n', encoding="utf-8")

            outside = Path(tmp) / "secret.jsonl"
            outside.write_text('{"type":"user"}\n', encoding="utf-8")
            escape_link = proj / "escape-999.jsonl"
            escape_link.symlink_to(outside)

            with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(root)}):
                # Found by known_path inside root.
                self.assertEqual(claude_find_transcript("abc-123", str(sess_file)), sess_file.resolve())
                # Found by session_id scan.
                self.assertEqual(claude_find_transcript("abc-123", None), sess_file.resolve())
                # Rejects path outside root.
                self.assertIsNone(claude_find_transcript(None, str(outside)))
                # Rejects symlink escaping root.
                self.assertIsNone(claude_find_transcript("escape-999", str(escape_link)))
                self.assertIsNone(claude_find_transcript("escape-999", None))
                # Rejects path traversal session_id.
                self.assertIsNone(claude_find_transcript("../secret", None))
                self.assertIsNone(claude_find_transcript("a/b", None))
                # Rejects mismatched session_id vs known_path stem.
                self.assertIsNone(claude_find_transcript("other-id", str(sess_file)))
                # Rejects directory.
                self.assertIsNone(claude_find_transcript(None, str(proj)))

    def test_parse_claude_records(self) -> None:
        # User string message.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": "2026-12-26T00:00:00Z",
            "message": {"content": "hello world"},
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "user")
        self.assertEqual(ev[0]["text"], "hello world")

        # Assistant text + tool_use.
        ev = claude_parse_record({
            "type": "assistant",
            "timestamp": "2026-12-26T00:00:01Z",
            "message": {
                "content": [
                    {"type": "thinking", "thinking": "ignored"},
                    {"type": "text", "text": "**bold** reply"},
                    {"type": "tool_use", "id": "tu_1", "name": "Bash", "input": {"command": "echo hi"}},
                    {
                        "type": "tool_use",
                        "id": "tu_2",
                        "name": "AskUserQuestion",
                        "input": {"questions": [{"question": "Continue?"}]},
                    },
                ],
            },
        })
        self.assertEqual([e["kind"] for e in ev], ["assistant", "tool_call", "tool_call"])
        self.assertEqual(ev[0]["text"], "**bold** reply")
        self.assertEqual(ev[1]["name"], "Bash")
        self.assertEqual(ev[1]["summary"], "echo hi")
        self.assertFalse(ev[1]["waiting"])
        self.assertEqual(ev[2]["name"], "AskUserQuestion")
        self.assertEqual(ev[2]["summary"], "Continue?")
        self.assertTrue(ev[2]["waiting"])

        # Tool result (list content + is_error).
        ev = claude_parse_record({
            "type": "user",
            "timestamp": "2026-12-26T00:00:02Z",
            "message": {
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "tu_1",
                        "is_error": True,
                        "content": [{"type": "text", "text": "boom"}],
                    },
                ],
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "tool_result")
        self.assertEqual(ev[0]["tool_use_id"], "tu_1")
        self.assertEqual(ev[0]["content"], "boom")
        self.assertTrue(ev[0]["is_error"])

        # Sidechain and meta records are ignored.
        self.assertEqual(claude_parse_record({"type": "user", "isSidechain": True, "message": {"content": "x"}}), [])
        self.assertEqual(claude_parse_record({"type": "user", "isMeta": True, "message": {"content": "x"}}), [])

    def test_parse_harness_markup_notices(self) -> None:
        ts = "2026-12-26T00:00:05Z"

        # 1. task-notification (real format with HTML entities in summary).
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<task-notification>\n"
                    "<task-id>bywy1l985</task-id>\n"
                    "<tool-use-id>repl_982db69e</tool-use-id>\n"
                    "<output-file>/tmp/tasks/bywy1l985.output</output-file>\n"
                    "<status>completed</status>\n"
                    '<summary>Background command "msg wait 2&gt;&amp;1" completed (exit code 0)</summary>\n'
                    "</task-notification>"
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "notice")
        self.assertEqual(ev[0]["notice_kind"], "task_notification")
        self.assertTrue(ev[0]["label"].startswith("background task completed: "))
        self.assertIn("2>&1", ev[0]["label"])
        self.assertIn("Task ID: bywy1l985", ev[0]["detail"])
        self.assertIn("Output file: /tmp/tasks/bywy1l985.output", ev[0]["detail"])

        # 2. Team mail notice inside task-notification, XML tag, and raw header line.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<task-notification>\n"
                    "<task-id>tm1</task-id>\n"
                    "<output-file>/tmp/tasks/tm1.output</output-file>\n"
                    "<status>completed</status>\n"
                    "<summary>Venus -&gt; Mars: standby</summary>\n"
                    "</task-notification>"
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "notice")
        self.assertEqual(ev[0]["notice_kind"], "team_mail")
        self.assertEqual(ev[0]["label"], "Venus -> Mars: standby")
        self.assertIn("Task ID: tm1", ev[0]["detail"])

        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<team-mail>\n"
                    "<sender>Venus</sender>\n"
                    "<recipient>Mars</recipient>\n"
                    "<subject>standby</subject>\n"
                    "Please hold deploy.\n"
                    "</team-mail>"
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "team_mail")
        self.assertEqual(ev[0]["label"], "Venus -> Mars: standby")

        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "#113371 [dasteam:4834] 22:01 PST Venus -> Mars (request): standby",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "team_mail")
        self.assertEqual(ev[0]["label"], "Venus -> Mars: standby")

        # 3. Slash command (combined with stdout in one record).
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<command-name>/model</command-name>\n"
                    "            <command-message>model</command-message>\n"
                    "            <command-args>sonnet</command-args>\n"
                    "<local-command-stdout>Set model to `Sonnet 5.5`</local-command-stdout>"
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "notice")
        self.assertEqual(ev[0]["notice_kind"], "command")
        self.assertEqual(ev[0]["label"], "/model sonnet")
        self.assertIn("Set model to `Sonnet 5.5`", ev[0]["detail"])

        # Slash command without args + standalone stdout record.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<command-name>/design-login</command-name>\n"
                    "            <command-message>design-login</command-message>\n"
                    "            <command-args></command-args>"
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "command")
        self.assertEqual(ev[0]["label"], "/design-login")

        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "<local-command-stdout>Set model to `Sonnet 5.5` and saved</local-command-stdout>",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "command_output")
        self.assertIn("Set model to `Sonnet 5.5`", ev[0]["detail"])

        # 4. system-reminder standalone -> notice with first line as label.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "<system-reminder>\nThe user named this session \"voice\".\nSecond line.\n</system-reminder>",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "notice")
        self.assertEqual(ev[0]["notice_kind"], "system_reminder")
        self.assertEqual(ev[0]["label"], 'system reminder: The user named this session "voice".')
        self.assertIn("Second line.", ev[0]["detail"])

        # system-reminder inside real user text -> stripped cleanly.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "Please continue.\n\n"
                    "<system-reminder>\n"
                    "<tools-used-before-summary>Bash, Read</tools-used-before-summary>\n"
                    "</system-reminder>\n\n"
                    "Summary: keep going."
                ),
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "user")
        self.assertNotIn("system-reminder", ev[0]["text"])
        self.assertNotIn("tools-used-before-summary", ev[0]["text"])
        self.assertIn("Please continue.", ev[0]["text"])
        self.assertIn("Summary: keep going.", ev[0]["text"])

        # 5. local-command-caveat -> dropped completely.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<local-command-caveat>The command below was run directly in Claude Code, "
                    "not sent to you as a request.</local-command-caveat>"
                ),
            },
        })
        self.assertEqual(ev, [])

        # 6. Unknown XML tag -> generic folded grey line (including closing tags with attributes).
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "<custom-harness-note id=\"42\">\nsome opaque payload\n</custom-harness-note id=\"42\">",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "notice")
        self.assertEqual(ev[0]["notice_kind"], "xml")
        self.assertIn("<custom-harness-note>", ev[0]["label"])
        self.assertEqual(ev[0]["detail"], "some opaque payload")

        # Real user text mentioning an inline tag stays a user event.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {"content": "how do I fix <div> alignment?"},
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["kind"], "user")
        self.assertEqual(ev[0]["text"], "how do I fix <div> alignment?")


class TestBridgeChatTailing(unittest.TestCase):
    def _bare_bridge(self, member: dict | None, session: dict | None) -> Bridge:
        b = object.__new__(Bridge)
        b.mg = FakeManaged(member)  # type: ignore[assignment]
        b.store = FakeStore(session)
        b._screens = {}
        return b

    def test_chat_target_filtering(self) -> None:
        b_claude = self._bare_bridge(
            {"name": "Alpha", "cli": "claude", "host": None},
            {"session_id": "s1", "transcript_path": "/x/s1.jsonl"},
        )
        target = b_claude._chat_target("Alpha")
        self.assertIsNotNone(target)
        assert target is not None
        self.assertEqual(target[0].cli, "claude")
        self.assertEqual(target[1], "s1")

        # Codex / agy / remote host / None all return None.
        self.assertIsNone(self._bare_bridge({"name": "B", "cli": "codex", "host": None}, None)._chat_target("B"))
        self.assertIsNone(self._bare_bridge({"name": "C", "cli": "agy", "host": None}, None)._chat_target("C"))
        self.assertIsNone(self._bare_bridge({"name": "D", "cli": "claude", "host": "remote"}, None)._chat_target("D"))
        self.assertIsNone(b_claude._chat_target(None))

    def test_read_transcript_slice_partial_and_symlink(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "projects"
            root.mkdir()
            f = root / "s.jsonl"
            line1 = json.dumps({"type": "user", "message": {"content": "one"}}) + "\n"
            f.write_text(line1, encoding="utf-8")

            root_real = root.resolve()
            key, off, data, skipped, skipping = _read_transcript_slice(f, root_real, 0, initial=True)
            self.assertIsNotNone(key)
            self.assertEqual(off, len(line1.encode()))
            self.assertEqual(skipped, 0)
            self.assertFalse(skipping)
            self.assertEqual(len(_parse_chat_lines(CLAUDE_CHAT_ADAPTER, data)), 1)

            # Append a partial line without trailing newline: offset must not advance.
            partial = '{"type":"assistant","message":{"con'
            with f.open("a", encoding="utf-8") as fh:
                fh.write(partial)
            key2, off2, data2, skipped2, skipping2 = _read_transcript_slice(f, root_real, off, initial=False)
            self.assertEqual(key2, key)
            self.assertEqual(off2, off)
            self.assertEqual(data2, b"")
            self.assertEqual(skipped2, 0)
            self.assertFalse(skipping2)

            # Finish the line.
            rest = 'tent":"two"}}\n'
            with f.open("a", encoding="utf-8") as fh:
                fh.write(rest)
            key3, off3, data3, skipped3, skipping3 = _read_transcript_slice(f, root_real, off2, initial=False)
            self.assertEqual(key3, key)
            self.assertGreater(off3, off2)
            self.assertEqual(skipped3, 0)
            self.assertFalse(skipping3)
            evs = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data3)
            self.assertEqual(len(evs), 1)
            self.assertEqual(evs[0]["text"], "two")

            # Reject symlink escaping root.
            outside = Path(tmp) / "outside.jsonl"
            outside.write_text(line1, encoding="utf-8")
            bad = root / "bad.jsonl"
            bad.symlink_to(outside)
            self.assertEqual(_read_transcript_slice(bad, root_real, 0, initial=True), (None, 0, b"", 0, False))

    def test_read_transcript_slice_large_line_and_cap_skip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "projects"
            root.mkdir()
            root_real = root.resolve()

            # 1 MiB line between two normal lines (live poll).
            f = root / "large.jsonl"
            normal1 = json.dumps({"type": "user", "message": {"content": "before"}}) + "\n"
            big_text = "A" * (1024 * 1024)
            big_line = json.dumps({"type": "assistant", "message": {"content": big_text}}) + "\n"
            normal2 = json.dumps({"type": "user", "message": {"content": "after"}}) + "\n"
            f.write_text(normal1, encoding="utf-8")
            key, off, data, skipped, skipping = _read_transcript_slice(f, root_real, 0, initial=True)
            self.assertEqual(skipped, 0)
            self.assertFalse(skipping)
            self.assertEqual(_parse_chat_lines(CLAUDE_CHAT_ADAPTER, data)[0]["text"], "before")

            with f.open("a", encoding="utf-8") as fh:
                fh.write(big_line + normal2)
            key2, off2, data2, skipped2, skipping2 = _read_transcript_slice(f, root_real, off, initial=False)
            self.assertEqual(key2, key)
            self.assertEqual(off2, f.stat().st_size)
            self.assertEqual(skipped2, 0)
            self.assertFalse(skipping2)
            evs = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data2)
            self.assertEqual([len(e["text"]) for e in evs], [len(big_text), len("after")])
            self.assertEqual(evs[1]["text"], "after")

            # Initial tail starting inside a >256 KiB line skips to its newline and parses what follows.
            f_init = root / "init_mid.jsonl"
            tail_after = json.dumps({"type": "user", "message": {"content": "tail-after"}}) + "\n"
            f_init.write_text(normal1 + big_line + tail_after, encoding="utf-8")
            _, off_i, data_i, skipped_i, skipping_i = _read_transcript_slice(f_init, root_real, 0, initial=True)
            self.assertEqual(off_i, f_init.stat().st_size)
            self.assertEqual(skipped_i, 0)
            self.assertFalse(skipping_i)
            evs_i = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data_i)
            self.assertEqual([e["text"] for e in evs_i], ["tail-after"])

            # Initial tail with a smaller chunk size still lands inside big_line and recovers tail_after.
            _, off_i2, data_i2, skipped_i2, skipping_i2 = _read_transcript_slice(
                f_init, root_real, 0, tail_bytes=64 * 1024, initial=True,
            )
            self.assertEqual(off_i2, f_init.stat().st_size)
            self.assertEqual(skipped_i2, 0)
            self.assertFalse(skipping_i2)
            # First read starts inside big_line (last 64 KiB contains only the end of big_line + tail_after).
            evs_i2 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data_i2)
            self.assertEqual([e["text"] for e in evs_i2], ["tail-after"])

            # Line exceeding the 16 MiB cap is skipped and emits skipped=1 while following line parses.
            f_huge = root / "huge.jsonl"
            huge_line = json.dumps({"type": "assistant", "message": {"content": "B" * (17 * 1024 * 1024)}}) + "\n"
            f_huge.write_text(normal1, encoding="utf-8")
            _, off_h, _, _, _ = _read_transcript_slice(f_huge, root_real, 0, initial=True)
            with f_huge.open("a", encoding="utf-8") as fh:
                fh.write(huge_line + normal2)
            _, off_h2, data_h2, skipped_h2, skipping_h2 = _read_transcript_slice(f_huge, root_real, off_h, initial=False)
            self.assertEqual(off_h2, f_huge.stat().st_size)
            self.assertEqual(skipped_h2, 1)
            self.assertFalse(skipping_h2)
            evs_h2 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data_h2)
            self.assertEqual([e["text"] for e in evs_h2], ["after"])

            # Oversized line split across polls emits skipped=1 once and resumes cleanly on newline.
            f_split = root / "split.jsonl"
            f_split.write_text(normal1, encoding="utf-8")
            _, off_s, _, _, _ = _read_transcript_slice(f_split, root_real, 0, initial=True)
            with f_split.open("a", encoding="utf-8") as fh:
                fh.write('{"type":"assistant","message":{"content":"' + ("C" * (17 * 1024 * 1024)))
            _, off_s2, data_s2, skipped_s2, skipping_s2 = _read_transcript_slice(
                f_split, root_real, off_s, initial=False, skipping=False,
            )
            self.assertEqual(off_s2, f_split.stat().st_size)
            self.assertEqual(data_s2, b"")
            self.assertEqual(skipped_s2, 1)
            self.assertTrue(skipping_s2)

            with f_split.open("a", encoding="utf-8") as fh:
                fh.write('"}}\n' + normal2)
            _, off_s3, data_s3, skipped_s3, skipping_s3 = _read_transcript_slice(
                f_split, root_real, off_s2, initial=False, skipping=skipping_s2,
            )
            self.assertEqual(off_s3, f_split.stat().st_size)
            self.assertEqual(skipped_s3, 0)
            self.assertFalse(skipping_s3)
            evs_s3 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER, data_s3)
            self.assertEqual([e["text"] for e in evs_s3], ["after"])

    def test_tail_chat_live_waiting_and_rotation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "claude"
            proj = cfg_dir / "projects" / "p"
            proj.mkdir(parents=True)
            tfile = proj / "sess1.jsonl"
            tfile.write_text(
                json.dumps({"type": "user", "message": {"content": "initial"}}) + "\n",
                encoding="utf-8",
            )
            bridge = self._bare_bridge(
                {"name": "Alpha", "cli": "claude", "host": None},
                {"session_id": "sess1", "transcript_path": str(tfile)},
            )
            ws = FakeWS()
            stop = threading.Event()
            with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(cfg_dir)}):
                th = threading.Thread(
                    target=bridge._tail_chat,
                    args=(ws, stop, "Alpha", CLAUDE_CHAT_ADAPTER, "sess1", str(tfile)),
                    kwargs={"poll_s": 0.03},
                    daemon=True,
                )
                th.start()
                try:
                    msgs = ws.wait_for(lambda ms: any(m.get("chat", {}).get("reset") for m in ms))
                    self.assertTrue(any(m["chat"].get("reset") for m in msgs))
                    self.assertEqual(msgs[0]["chat"]["events"][0]["text"], "initial")

                    # Live append AskUserQuestion -> waiting=True ("question").
                    with tfile.open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps({
                            "type": "assistant",
                            "message": {"content": [{
                                "type": "tool_use",
                                "id": "q1",
                                "name": "AskUserQuestion",
                                "input": {"questions": [{"question": "Pick one?"}]},
                            }]},
                        }) + "\n")
                    msgs = ws.wait_for(lambda ms: any(m["chat"].get("waiting") is True for m in ms))
                    wait_msg = next(m["chat"] for m in msgs if m["chat"].get("waiting") is True)
                    self.assertEqual(wait_msg["wait_reason"], "question")

                    # Result clears waiting.
                    with tfile.open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps({
                            "type": "user",
                            "message": {"content": [{
                                "type": "tool_result",
                                "tool_use_id": "q1",
                                "content": "option A",
                            }]},
                        }) + "\n")
                    msgs = ws.wait_for(
                        lambda ms: len([m for m in ms if m["chat"].get("waiting") is False]) >= 2
                    )
                    self.assertFalse(msgs[-1]["chat"]["waiting"])

                    # Pane permission signal sets waiting=True ("permission").
                    bridge._screens["Alpha"] = {"state": "permission"}
                    msgs = ws.wait_for(
                        lambda ms: any(m["chat"].get("wait_reason") == "permission" for m in ms)
                    )
                    self.assertTrue(any(m["chat"].get("wait_reason") == "permission" for m in msgs))
                    bridge._screens.clear()

                    # Truncation / rotation triggers a clean reset.
                    tfile.write_text(
                        json.dumps({"type": "user", "message": {"content": "rotated"}}) + "\n",
                        encoding="utf-8",
                    )
                    msgs = ws.wait_for(
                        lambda ms: sum(1 for m in ms if m["chat"].get("reset")) >= 2
                    )
                    last_reset = [m["chat"] for m in msgs if m["chat"].get("reset")][-1]
                    self.assertEqual(last_reset["events"][0]["text"], "rotated")
                finally:
                    stop.set()
                    th.join(2)

    def test_tail_chat_skips_oversized_line(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "claude"
            proj = cfg_dir / "projects" / "p"
            proj.mkdir(parents=True)
            tfile = proj / "sess_big.jsonl"
            tfile.write_text(
                json.dumps({"type": "user", "message": {"content": "start"}}) + "\n",
                encoding="utf-8",
            )
            bridge = self._bare_bridge(
                {"name": "Alpha", "cli": "claude", "host": None},
                {"session_id": "sess_big", "transcript_path": str(tfile)},
            )
            ws = FakeWS()
            stop = threading.Event()
            with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(cfg_dir)}):
                th = threading.Thread(
                    target=bridge._tail_chat,
                    args=(ws, stop, "Alpha", CLAUDE_CHAT_ADAPTER, "sess_big", str(tfile)),
                    kwargs={"poll_s": 0.03},
                    daemon=True,
                )
                th.start()
                try:
                    ws.wait_for(lambda ms: any(m.get("chat", {}).get("reset") for m in ms))
                    with tfile.open("a", encoding="utf-8") as fh:
                        fh.write(json.dumps({
                            "type": "assistant",
                            "message": {"content": "X" * (17 * 1024 * 1024)},
                        }) + "\n")
                        fh.write(json.dumps({
                            "type": "user",
                            "message": {"content": "recovered"},
                        }) + "\n")
                    msgs = ws.wait_for(
                        lambda ms: any(
                            ev.get("text") == "recovered"
                            for m in ms
                            for ev in m.get("chat", {}).get("events", [])
                        )
                    )
                    all_events = [ev for m in msgs for ev in m.get("chat", {}).get("events", [])]
                    notices = [ev for ev in all_events if ev.get("kind") == "notice"]
                    self.assertEqual(len(notices), 1)
                    self.assertEqual(notices[0]["text"], "record too large, skipped")
                    self.assertTrue(any(ev.get("text") == "recovered" for ev in all_events))
                finally:
                    stop.set()
                    th.join(2)

    def test_update_pending_questions(self) -> None:
        pending: set[str] = set()
        _update_pending_questions(pending, [{"kind": "tool_call", "id": "a", "waiting": True}])
        self.assertEqual(pending, {"a"})
        _update_pending_questions(pending, [{"kind": "tool_result", "tool_use_id": "a"}])
        self.assertEqual(pending, set())


CHAT_JS = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
class Node {
  constructor(tag) {
    this.tag = tag; this.children = []; this.parentNode = null; this.hidden = false;
    this.textContent = ""; this.value = ""; this.title = ""; this.className = "";
    this.attrs = {}; this.on = {}; this.open = false; this.scrollTop = 0; this.scrollHeight = 100; this.clientHeight = 50;
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  append(...kids) { for (const k of kids) { if (!k) continue; k.parentNode = this; this.children.push(k); } }
  replaceChildren(...kids) { this.children = []; this.append(...kids.filter(Boolean)); }
  replaceWith(n) {
    if (!this.parentNode) return;
    const i = this.parentNode.children.indexOf(this);
    if (i >= 0) { this.parentNode.children[i] = n; n.parentNode = this.parentNode; }
    this.parentNode = null;
  }
  addEventListener(k, f) { this.on[k] = f; }
  focus() { this.focused = true; }
  querySelectorAll() { return []; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
}
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); attrs = attrs || {};
  n.className = attrs.class || ""; n.textContent = attrs.text || ""; n.title = attrs.title || "";
  if (attrs.hidden) n.hidden = true;
  for (const [k, v] of Object.entries(attrs)) {
    if (k.startsWith("on")) n.on[k.slice(2)] = v;
    else if (k !== "class" && k !== "text" && k !== "title" && k !== "hidden") n.setAttribute(k, v);
  }
  n.append(...kids.flat().filter(k => k != null && typeof k === "object"));
  return n;
};
const notes = [];
const termNote = (c, text, bad) => { c.note.textContent = text; notes.push([text, Boolean(bad)]); };
const termFit = c => { c.fitted = (c.fitted || 0) + 1; };
// Stub safe markdown helper to verify HTML is never emitted unsanitized.
let qMdReady = null;
const DOMPurify = undefined;
const questionMarkdownHtml = () => "";
eval(
  ["CHAT_WAIT_TEXT", "CHAT_STICK_PX"].map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n")
  + "\n"
  + ["termChatSafeMarkdown", "termChatUpgradeMarkdown", "termChatNoticeIcon", "termChatBuildNotice",
     "termChatUpdateToolGroup", "termChatBuildTool", "termChatScrollStick",
     "termChatRenderAll", "termChatAppendNode", "termChatReset", "termSetView", "termChatSend",
     "termChatApply", "termChatClear"].map(fn).join("\n")
  + "\nglobalThis.T = { termChatApply, termSetView, termChatSend, termChatClear };"
);
const sent = [];
const c = {
  cli: "claude",
  view: "terminal",
  chatAvailable: false,
  chatWaiting: false,
  chatStick: true,
  chatEvents: [],
  chatResults: Object.create(null),
  chatTools: Object.create(null),
  host: new Node("div"),
  chatPane: el("div", { hidden: true }),
  chatLog: new Node("div"),
  chatWait: new Node("div"),
  chatInput: new Node("textarea"),
  chatBtn: el("button", { hidden: true, text: "Chat" }),
  note: new Node("div"),
  xt: { focus() { this.focused = true; } },
  ws: { readyState: 1, send(buf) { sent.push(Buffer.from(buf).toString("utf8")); } },
};
// Initially hidden button, terminal view active.
assert.equal(c.chatBtn.hidden, true);
assert.equal(c.chatPane.hidden, true);
assert.equal(c.host.hidden, false);

// Bridge reports available=true -> button becomes visible.
T.termChatApply(c, { available: true, cli: "claude" });
assert.equal(c.chatBtn.hidden, false);

// Push a turn with unsafe text + tool call + tool result.
T.termChatApply(c, {
  reset: true,
  events: [
    { kind: "user", text: "run ls" },
    { kind: "assistant", text: "<script>alert(1)</script> done" },
    { kind: "tool_call", id: "t1", name: "Bash", summary: "ls -la", input: "{\"command\":\"ls -la\"}" },
  ],
  waiting: false,
});
T.termSetView(c, "chat");
assert.equal(c.view, "chat");
assert.equal(c.host.hidden, true);
assert.equal(c.chatPane.hidden, false);
assert.equal(c.chatBtn.textContent, "Terminal");
assert.equal(c.chatBtn.getAttribute("aria-pressed"), "true");

// Check raw HTML stayed as plain text, not an innerHTML element.
const asstText = c.chatLog.all().find(n => n.className === "tchat-text" && n.textContent.includes("<script>"));
assert.ok(asstText, "assistant unsafe text must be rendered as textContent");
assert.equal(asstText.innerHTML, undefined);

// Notice event renders safely as plain text.
T.termChatApply(c, {
  events: [{ kind: "notice", text: "record too large, skipped" }],
  waiting: false,
});
const noticeEl = c.chatLog.all().find(n => n.className === "tchat-empty" && n.textContent === "record too large, skipped");
assert.ok(noticeEl, "notice event must render as plain text");
assert.equal(noticeEl.innerHTML, undefined);

// Tool call starts folded inside a collapsed Tool calls group and updates in place with result.
let group = c.chatLog.all().find(n => n.tag === "details" && n.className.includes("tchat-tool-group"));
assert.ok(group, "tool call must render inside a tool-group details element");
assert.equal(group.open, false);
assert.ok(group.className.includes("running"));
assert.ok(group.all().some(n => n.textContent === "Tool calls (1)"));
assert.ok(group.all().some(n => n.textContent === "Bash"));
assert.ok(group.all().some(n => n.textContent === "running…"));

let details = group.all().find(n => n.tag === "details" && n.className.includes("tchat-tool") && !n.className.includes("group"));
assert.ok(details);
assert.equal(details.open, false);
assert.ok(details.all().some(n => n.textContent === "Bash"));
assert.ok(details.all().some(n => n.textContent === "ls -la"));
assert.ok(details.all().some(n => n.textContent === "running…"));

T.termChatApply(c, {
  events: [{ kind: "tool_result", tool_use_id: "t1", content: "README.md", is_error: false }],
  waiting: false,
});
details = group.all().find(n => n.tag === "details" && n.className.includes("tchat-tool") && !n.className.includes("group"));
assert.ok(details.all().some(n => n.textContent === "README.md"));
assert.ok(details.all().some(n => n.textContent === "done"));
assert.ok(!group.className.includes("running"));
assert.ok(group.all().some(n => n.className.includes("tchat-tool-group-status") && n.textContent === "done"));

// Consecutive tool calls append in place to the same group, preserving open state, and reflect error status on header.
T.termChatApply(c, {
  reset: true,
  events: [
    { kind: "tool_call", id: "g1", name: "Read", summary: "a.py", input: "{}" },
  ],
  waiting: false,
});
const gNode = c.chatLog.all().find(n => n.tag === "details" && n.className.includes("tchat-tool-group"));
assert.ok(gNode);
assert.equal(gNode.open, false);
gNode.open = true;
T.termChatApply(c, {
  events: [
    { kind: "tool_call", id: "g2", name: "Edit", summary: "a.py", input: "{}" },
  ],
  waiting: false,
});
const gNodesAfter = c.chatLog.all().filter(n => n.tag === "details" && n.className.includes("tchat-tool-group"));
assert.equal(gNodesAfter.length, 1, "consecutive tool calls must share one group");
assert.equal(gNodesAfter[0], gNode, "group node must be appended in place, not rebuilt");
assert.equal(gNode.open, true, "open group must stay open when a new tool call appends");
assert.ok(gNode.all().some(n => n.textContent === "Tool calls (2)"));
assert.ok(gNode.all().some(n => n.className === "tchat-tool-group-last" && n.textContent === "Edit"));
assert.ok(gNode.className.includes("running"));

T.termChatApply(c, {
  events: [
    { kind: "tool_result", tool_use_id: "g1", content: "ok", is_error: false },
    { kind: "tool_result", tool_use_id: "g2", content: "boom", is_error: true },
  ],
  waiting: false,
});
assert.ok(gNode.className.includes("err"), "group header must show error class when any call fails");
assert.ok(gNode.all().some(n => n.className.includes("tchat-tool-group-status") && n.textContent === "error"));

// Structured notices render as folded grey lines with icon and plain-text detail (no raw HTML),
// and a notice between tool calls starts a new group.
T.termChatApply(c, {
  events: [
    { kind: "notice", notice_kind: "task_notification", label: "background task completed: test", detail: "Task ID: t99\n<b>raw</b>" },
    { kind: "notice", notice_kind: "team_mail", label: "Venus -> Mars: standby", detail: "from Venus" },
    { kind: "notice", notice_kind: "command", label: "/model sonnet", detail: "" },
    { kind: "notice", notice_kind: "command_output", label: "Set model", detail: "Set model to Sonnet" },
    { kind: "notice", notice_kind: "system_reminder", label: "system reminder: note", detail: "full reminder" },
    { kind: "notice", notice_kind: "xml", label: "<custom> hi", detail: "hi" },
    { kind: "tool_call", id: "g3", name: "Bash", summary: "echo ok", input: "{}" },
  ],
  waiting: false,
});
const noticeEls = c.chatLog.all().filter(n => n.tag === "details" && n.className === "tchat-notice");
assert.equal(noticeEls.length, 5, "command_output must fold into preceding command notice");
for (const ne of noticeEls) {
  assert.equal(ne.open, false);
  assert.equal(ne.innerHTML, undefined);
  assert.ok(ne.all().some(n => n.className === "tchat-notice-ico"));
}
const cmdNotice = noticeEls.find(n => n.getAttribute("data-notice-kind") === "command");
assert.ok(cmdNotice && cmdNotice.all().some(n => n.className === "tchat-notice-detail" && n.textContent.includes("Set model to Sonnet")));
const taskNotice = noticeEls.find(n => n.getAttribute("data-notice-kind") === "task_notification");
assert.ok(taskNotice && taskNotice.all().some(n => n.className === "tchat-notice-detail" && n.textContent.includes("<b>raw</b>")));
assert.equal(c.chatLog.all().filter(n => n.tag === "details" && n.className.includes("tchat-tool-group")).length, 2,
  "a notice between tool calls must start a new group");

// Send prompt from box -> c.xt.paste(text) then binary WebSocket "\r".
const pasted = [];
c.xt.paste = t => {
  pasted.push(t);
  c.ws.send(new TextEncoder().encode("\x1b[200~" + t + "\x1b[201~"));
};
c.chatInput.value = "hello claude";
T.termChatSend(c);
assert.deepEqual(pasted, ["hello claude"]);
assert.deepEqual(sent, ["\x1b[200~hello claude\x1b[201~", "\r"]);
assert.equal(c.chatInput.value, "");

// Multi-line Shift+Enter prompt goes through c.xt.paste before Enter.
pasted.length = 0;
sent.length = 0;
c.chatInput.value = "line one\nline two";
T.termChatSend(c);
assert.deepEqual(pasted, ["line one\nline two"]);
assert.deepEqual(sent, ["\x1b[200~line one\nline two\x1b[201~", "\r"]);
assert.equal(c.chatInput.value, "");

// Waiting signal switches back to terminal view and shows notice.
T.termChatApply(c, { waiting: true, wait_reason: "permission" });
assert.equal(c.view, "terminal");
assert.equal(c.host.hidden, false);
assert.equal(c.chatPane.hidden, true);
assert.equal(c.note.textContent, "waiting for you in the terminal");
assert.equal(c.chatWait.textContent, "waiting for you in the terminal");

// Clearing waiting removes notice; clear hides button.
T.termChatApply(c, { waiting: false, wait_reason: null });
assert.equal(c.note.textContent, "");
T.termChatClear(c);
assert.equal(c.chatBtn.hidden, true);
"""


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class TestChatViewJS(unittest.TestCase):
    def test_chat_view_behavior(self) -> None:
        proc = subprocess.run(
            ["node", "-e", CHAT_JS, str(PAGE)],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")


if __name__ == "__main__":
    unittest.main()
