# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Unit tests for the chat-view adapter seam (Claude Code, Codex, agy), bridge transcript tailing, and page JS."""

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
    AgyChatParser,
    CHAT_ADAPTERS,
    CLAUDE_CHAT_ADAPTER,
    agy_find_transcript,
    agy_read_full_checkpoint,
    claude_find_transcript,
    claude_parse_record,
    codex_find_transcript,
    codex_parse_record,
    get_chat_adapter,
)
from dasteam.managed.bridge import (
    Bridge,
    CHAT_HISTORY_BYTES_MAX,
    CHAT_MAIL_BODY_MAX,
    CHAT_MAIL_LIMIT,
    CHAT_TAIL_BYTES,
    _chat_mail_rows,
    _filter_and_enrich_compaction,
    _last_prompt,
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
    def test_four_clis_registered(self) -> None:
        self.assertIs(get_chat_adapter("claude"), CLAUDE_CHAT_ADAPTER)
        self.assertIs(get_chat_adapter("CLAUDE"), CLAUDE_CHAT_ADAPTER)
        self.assertEqual(sorted(CHAT_ADAPTERS), ["agy", "claude", "codex", "grok"])
        for cli in ("shell", "", None):
            self.assertIsNone(get_chat_adapter(cli), f"unexpected adapter for {cli!r}")
        for cli, adapter in CHAT_ADAPTERS.items():
            self.assertEqual(adapter.cli, cli)
            # The capabilities go to the page as JSON, with the same keys for every CLI.
            self.assertEqual(json.loads(json.dumps(dict(adapter.input))), dict(adapter.input))
            self.assertEqual(sorted(adapter.input), ["compact", "edit", "held", "queue_reported", "queues", "send_now", "stop"])
        # What is not established for a CLI is not offered.
        self.assertEqual(dict(CHAT_ADAPTERS["agy"].input), {
            "queues": True, "queue_reported": False, "send_now": {"keys": "\x1bm", "interrupts": False},
            "held": {"until": "turn_end", "joined": True}, "edit": None, "stop": None,
            "compact": {"command": "/compact", "text": True, "answers": True}})
        codex = CHAT_ADAPTERS["codex"].input
        self.assertEqual(codex["send_now"], {"keys": "\x1b"})
        self.assertIsNone(codex["edit"])
        self.assertEqual(codex["stop"], {"keys": "\x1b", "safe_on_prompt": False})
        self.assertEqual(CLAUDE_CHAT_ADAPTER.input["edit"], {"take_back": "\x1b[A", "clear_line": "\x15\x7f", "takes_all": True})

    def test_context_meter_claude(self) -> None:
        meter = CLAUDE_CHAT_ADAPTER.make_meter()

        def at(minute: float) -> str:
            return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(1_790_000_000 + minute * 60))

        def reply(model: str, new: int, read: int, wrote: int, minute: float = 0, **extra: object) -> dict:
            return {"type": "assistant", "timestamp": at(minute), **extra, "message": {"model": model, "content": [], "usage": {
                "input_tokens": new, "cache_read_input_tokens": read, "cache_creation_input_tokens": wrote, "output_tokens": 9}}}

        def boundary(trigger: str, before: int, minute: float) -> dict:
            return {"type": "system", "subtype": "compact_boundary", "timestamp": at(minute),
                    "compactMetadata": {"trigger": trigger, "preTokens": before, "postTokens": 49000, "durationMs": 120000}}

        self.assertIsNone(meter.value())
        meter.feed(reply("claude-opus-5-6", 2, 300000, 500))
        usual = {"tokens": 300502, "window": 1_000_000, "compact_at": 367000, "about": True}
        self.assertEqual(meter.value(), usual)
        # Sub-agents' replies, the CLI's own error replies and records without usage say nothing.
        meter.feed(reply("claude-opus-5-6", 2, 5, 5, isSidechain=True))
        meter.feed(reply("<synthetic>", 0, 0, 0))
        meter.feed({"type": "user", "message": {"content": "hi"}})
        self.assertEqual(meter.value(), usual)
        # Neither a `/compact` nor the compaction of an idle session is the point where a full one is
        # compacted; the fill they leave is known all the same.
        meter.feed(boundary("manual", 900000, 3))
        meter.feed(boundary("auto", 267000, 56))
        self.assertEqual(meter.value(), {"tokens": 49000, "window": 1_000_000, "compact_at": 367000, "about": True})
        meter.feed(reply("claude-opus-5-6", 2, 190000, 0, 60))
        meter.feed(boundary("auto", 192000, 63))
        self.assertEqual(meter.value(), {"tokens": 49000, "window": 1_000_000, "compact_at": 192000, "about": False})
        meter.feed(boundary("auto", 191000, 64))  # the largest is kept
        self.assertEqual(meter.value()["compact_at"], 192000)
        # A model whose window is not known: the tokens alone, until a compaction is seen.
        for model in ("claude-opus-4-6", "claude-opus-50", "other"):
            meter = CLAUDE_CHAT_ADAPTER.make_meter()
            meter.feed(reply(model, 2, 5, 5))
            self.assertEqual(meter.value(), {"tokens": 12, "window": None, "compact_at": None, "about": True}, model)
        meter.feed(boundary("auto", 180000, 1))
        self.assertEqual(meter.value()["compact_at"], 180000)

    def test_context_meter_codex_and_agy(self) -> None:
        meter = CHAT_ADAPTERS["codex"].make_meter()
        info = {"total_token_usage": {"total_tokens": 900000}, "last_token_usage": {"total_tokens": 129200}, "model_context_window": 258400}
        meter.feed({"type": "event_msg", "payload": {"type": "token_count", "info": info}})
        meter.feed({"type": "event_msg", "payload": {"type": "token_count", "info": None}})
        self.assertEqual(meter.value(), {"tokens": 129200, "window": 258400, "compact_at": 244800, "about": True})
        meter.feed({"type": "compacted", "payload": {"message": ""}})
        self.assertIsNone(meter.value())

        meter = CHAT_ADAPTERS["agy"].make_meter()
        response = {"type": "PLANNER_RESPONSE", "input_tokens": 1200, "cache_read_tokens": 98800}
        meter.feed(response)
        meter.feed({"type": "GENERIC", "content": "x"})
        self.assertEqual(meter.value(), {"tokens": 100000, "window": None, "compact_at": 513000, "about": True})
        # One that was asked for says nothing of where the CLI compacts by itself.
        meter.feed({"type": "USER_INPUT", "content": "<USER_REQUEST>\n/compact the PRs\n</USER_REQUEST>"})
        meter.feed({"type": "CHECKPOINT", "content": "# Resuming"})
        self.assertIsNone(meter.value())
        meter.feed(response)
        self.assertEqual(meter.value()["compact_at"], 513000)
        meter.feed({"type": "PLANNER_RESPONSE", "input_tokens": 1000, "cache_read_tokens": 510000})
        meter.feed({"type": "CHECKPOINT", "content": "# Resuming"})
        meter.feed({"type": "PLANNER_RESPONSE", "content": "no counts"})
        self.assertIsNone(meter.value())
        meter.feed(response)
        self.assertEqual(meter.value(), {"tokens": 100000, "window": None, "compact_at": 511000, "about": False})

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
        self.assertEqual(ev[1]["input"], "echo hi", "a shell command's input is the command itself")
        self.assertIn('"questions"', ev[2]["input"])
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
        self.assertEqual(ev[0]["label"], "Background task finished")
        self.assertEqual(ev[0]["summary"], 'Background command "msg wait 2>&1" completed (exit code 0)')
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
        self.assertEqual(ev[0]["label"], "Team mail")
        self.assertEqual(ev[0]["summary"], "Venus -> Mars: standby")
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
        self.assertEqual(ev[0]["label"], "Team mail")
        self.assertEqual(ev[0]["summary"], "Venus -> Mars: standby")

        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "#113371 [dasteam:4834] 22:01 PST Venus -> Mars (request): standby",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "team_mail")
        self.assertEqual(ev[0]["label"], "Team mail")
        self.assertEqual(ev[0]["summary"], "Venus -> Mars: standby")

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
        self.assertEqual(ev[0]["label"], "/model")
        self.assertEqual(ev[0]["summary"], "sonnet")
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
        self.assertEqual(ev[0]["summary"], "")

        # A command with its output and no arguments: the output's first line is its one line.
        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": (
                    "<command-name>/login</command-name>\n"
                    "<command-message>login</command-message>\n"
                    "<local-command-stdout>Login successful\nmore</local-command-stdout>"
                ),
            },
        })
        self.assertEqual((ev[0]["label"], ev[0]["summary"]), ("/login", "Login successful"))

        ev = claude_parse_record({
            "type": "user",
            "timestamp": ts,
            "message": {
                "content": "<local-command-stdout>Set model to `Sonnet 5.5` and saved</local-command-stdout>",
            },
        })
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["notice_kind"], "command_output")
        self.assertEqual(ev[0]["summary"], "Set model to `Sonnet 5.5` and saved")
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
        self.assertEqual(ev[0]["label"], "System reminder")
        self.assertEqual(ev[0]["summary"], 'The user named this session "voice".')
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
        self.assertEqual(ev[0]["label"], "<custom-harness-note>")
        self.assertEqual(ev[0]["summary"], "some opaque payload")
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

    def test_pasted_content_is_unwrapped(self) -> None:
        def paste(text: str, pid: str = "9b1f") -> str:
            return f'<pasted_content id="{pid}">\n{text}\n</pasted_content id="{pid}">'

        def parse(content: object) -> list[dict]:
            return claude_parse_record({"type": "user", "timestamp": "2026-12-26T00:00:05Z", "message": {"content": content}})

        links = "Links like this are not clickable.\n\n- Local copy: /work/src/lib.spec\n- Proofs: lib.proof, in the same folder."
        notification = "<task-notification>\n<status>completed</status>\n</task-notification>"
        reminder = "<system-reminder>quoted</system-reminder>"
        ab, cd = paste("a\nb"), paste("c\nd")
        cases = [
            # The two forms Claude Code 2.1.358 records for a multi-line message sent from the chat view.
            ("wrapped", f"\n\n{paste(links)}\n", links),
            ("not wrapped", "Links do not work\n- Local copy: /work/src/lib.spec", "Links do not work\n- Local copy: /work/src/lib.spec"),
            ("typed text around", f"Missed this: \n\n{ab}\n\n can you see it?", "Missed this: \n\na\nb\n\n can you see it?"),
            ("two blocks, one id", f"{ab}\n and \n\n{cd}\n", "a\nb\n and \n\nc\nd"),
            ("two blocks, two ids", f"{paste('a', '1')}\n{paste('b', '2')}", "a\nb"),
            ("blank lines kept", paste("a\n\n\n\nb"), "a\n\n\n\nb"),
            ("blank lines kept, not wrapped", "a\n\n\n\nb", "a\n\n\n\nb"),
            # What was pasted is the user's text, also when it looks like the harness's.
            ("markup pasted", paste(notification), notification),
            ("reminder pasted", f"{paste(reminder)}\n<system-reminder>real</system-reminder>", reminder),
            ("mail header pasted", paste("#12 [t:1] 10:00 A -> B: hi"), "#12 [t:1] 10:00 A -> B: hi"),
        ]
        # Only the exact form is a paste.
        cases += [(f"mention {i}", text, text) for i, text in enumerate((
            "what does <pasted_content id=\"9b1f\"> mean?",
            'the log has <pasted_content id="9b1f">x</pasted_content id="9b1f"> in it',
            'ids differ: <pasted_content id="1">\nx\n</pasted_content id="2">',
            'no id at the end: <pasted_content id="1">\nx\n</pasted_content>',
        ))]
        for name, raw, want in cases:
            with self.subTest(name):
                self.assertEqual([(e["kind"], e.get("text")) for e in parse(raw)], [("user", want)])
                self.assertEqual([e.get("text") for e in parse([{"type": "text", "text": raw}])], [want])

        # A message held in the queue is recorded in the same form, and so is its delivery.
        ev = claude_parse_record({"type": "queue-operation", "operation": "enqueue", "content": paste(links)})
        self.assertEqual([(e["kind"], e["text"]) for e in ev], [("queue", links)])
        ev = claude_parse_record({"type": "attachment", "attachment": {"type": "queued_command", "prompt": paste(links)}})
        self.assertEqual([(e["kind"], e["text"]) for e in ev], [("user", links)])
        # A paste quoted inside the harness's own markup does not make that a message of the user.
        ev = parse(f"<task-notification>\n<status>completed</status>\n<result>{paste('x')}</result>\n</task-notification>")
        self.assertEqual([e["kind"] for e in ev], ["notice"])

    def test_parse_queue_turn_and_delivery_records(self) -> None:
        ts = "2026-12-26T00:00:05Z"

        # A typed prompt starts a turn; the turn's duration record ends it.
        ev = claude_parse_record({"type": "user", "timestamp": ts, "promptSource": "typed", "message": {"content": "go"}})
        self.assertEqual([(e["kind"], e.get("state")) for e in ev], [("turn", "start"), ("user", None)])
        ev = claude_parse_record({"type": "system", "subtype": "turn_duration", "timestamp": ts, "durationMs": 12})
        self.assertEqual(ev, [{"kind": "turn", "state": "end", "ts": ev[0]["ts"]}])
        self.assertIsInstance(ev[0]["ts"], float)
        self.assertEqual(claude_parse_record({"type": "system", "subtype": "stop_hook_summary", "timestamp": ts}), [])
        # A tool result is no prompt and starts nothing.
        ev = claude_parse_record({
            "type": "user", "timestamp": ts,
            "message": {"content": [{"type": "tool_result", "tool_use_id": "t", "content": "ok"}]},
        })
        self.assertEqual([e["kind"] for e in ev], ["tool_result"])

        # The CLI's queue: a message of the user is reported, harness content is not.
        for op in ("enqueue", "remove", "popAll"):
            ev = claude_parse_record({"type": "queue-operation", "operation": op, "timestamp": ts, "content": "also do X  "})
            self.assertEqual(ev, [{"kind": "queue", "op": op, "text": "also do X", "ts": ev[0]["ts"]}])
        self.assertEqual(claude_parse_record({"type": "queue-operation", "operation": "dequeue", "timestamp": ts}), [])
        for content in (
            '<event kind="repl-eval" at="x" eval="1"></event>',
            "<task-notification>\n<task-id>b1</task-id>\n<status>completed</status>\n</task-notification>",
        ):
            self.assertEqual(
                claude_parse_record({"type": "queue-operation", "operation": "enqueue", "timestamp": ts, "content": content}), [],
            )

        # A queued message delivered within the turn is an attachment record, shown as the user's message.
        ev = claude_parse_record({
            "type": "attachment", "timestamp": "2026-12-26T00:00:09Z", "isSidechain": False,
            "attachment": {
                "type": "queued_command", "prompt": "also do X", "commandMode": "prompt",
                "origin": {"kind": "human"}, "timestamp": ts,
            },
        })
        self.assertEqual(ev, [{"kind": "user", "text": "also do X", "ts": ev[0]["ts"]}])
        self.assertEqual(ev[0]["ts"], claude_parse_record({"type": "system", "subtype": "turn_duration", "timestamp": ts})[0]["ts"])
        # A background task's notification delivered the same way is a notice, never a user bubble.
        ev = claude_parse_record({
            "type": "attachment", "timestamp": ts,
            "attachment": {
                "type": "queued_command", "commandMode": "task-notification",
                "prompt": "<task-notification>\n<status>completed</status>\n<summary>Re-arm the listener</summary>\n</task-notification>",
            },
        })
        self.assertEqual([(e["kind"], e["label"], e["summary"]) for e in ev], [("notice", "Background task finished", "Re-arm the listener")])
        # Other attachments and meta deliveries show nothing.
        self.assertEqual(claude_parse_record({"type": "attachment", "timestamp": ts, "attachment": {"type": "date"}}), [])
        self.assertEqual(claude_parse_record({
            "type": "attachment", "timestamp": ts,
            "attachment": {"type": "queued_command", "prompt": "hidden", "isMeta": True},
        }), [])

        # The CLI's interruption marker is a notice, in both of its forms.
        for text in ("[Request interrupted by user]", "[Request interrupted by user for tool use]"):
            ev = claude_parse_record({"type": "user", "timestamp": ts, "message": {"content": [{"type": "text", "text": text}]}})
            self.assertEqual([(e["kind"], e["notice_kind"], e["label"]) for e in ev], [("notice", "interrupted", "Interrupted")])

    def test_claude_scheduled_task_fire_records(self) -> None:
        # Exact 4-record shape observed in Claude Code 2.1.358 when a scheduled task fires.
        prompt = "Reminder: check whether PR #10785 is merged and report status to the team lead. " + ("x" * 180)
        prompt_trunc = prompt[:200]
        records = [
            {
                "type": "queue-operation",
                "operation": "enqueue",
                "timestamp": "2026-12-29T22:58:00.169Z",
                "sessionId": "1fb39ac6-61cd-4863-9153-d53e5427d321",
                "content": prompt,
            },
            {
                "type": "queue-operation",
                "operation": "dequeue",
                "timestamp": "2026-12-29T22:58:00.325Z",
                "sessionId": "1fb39ac6-61cd-4863-9153-d53e5427d321",
            },
            {
                "isSidechain": False,
                "type": "system",
                "subtype": "scheduled_task_fire",
                "content": "Running scheduled task (Dec 29 2:58pm)",
                "isMeta": False,
                "timestamp": "2026-12-29T22:58:00.162Z",
                "uuid": "56287f60-f584-4f1b-84ff-0d1651615d84",
                "taskId": "26c7a8c3",
                "cron": "58 14 29 12 *",
                "prompt": prompt_trunc,
            },
            {
                "isSidechain": False,
                "type": "user",
                "message": {"role": "user", "content": prompt},
                "isMeta": True,
                "timestamp": "2026-12-29T22:58:00.370Z",
                "promptSource": "system",
                "wakeupSource": "schedule_wakeup",
                "scheduledTaskId": "26c7a8c3",
                "scheduledFireId": "56287f60-f584-4f1b-84ff-0d1651615d84",
                "turnOrigin": "scheduled",
            },
        ]
        events = [ev for rec in records for ev in claude_parse_record(rec)]
        self.assertEqual([e["kind"] for e in events], ["queue", "notice", "turn", "queue"])
        self.assertEqual((events[0]["op"], events[0]["text"]), ("enqueue", prompt))
        notice = events[1]
        self.assertEqual(notice["notice_kind"], "scheduled_task")
        self.assertEqual(notice["label"], "Scheduled task")
        self.assertTrue(notice["summary"].startswith("Reminder: check whether PR #10785 is merged"))
        self.assertIn("Task ID: 26c7a8c3", notice["detail"])
        self.assertIn("Cron: 58 14 29 12 *", notice["detail"])
        self.assertIn(prompt_trunc, notice["detail"])
        self.assertEqual(events[2]["state"], "start")
        self.assertEqual((events[3]["op"], events[3]["text"]), ("remove", prompt))
        self.assertFalse(any(e["kind"] == "user" for e in events))

        # Minimal isMeta=True + promptSource=system user record also removes the queued prompt without creating a user bubble.
        minimal = claude_parse_record({
            "type": "user",
            "isMeta": True,
            "promptSource": "system",
            "timestamp": "2026-12-29T22:58:00.370Z",
            "message": {"role": "user", "content": "Scheduled check"},
        })
        self.assertEqual([e["kind"] for e in minimal], ["turn", "queue"])
        self.assertEqual((minimal[1]["op"], minimal[1]["text"]), ("remove", "Scheduled check"))


SCENE_SID = "0a1b2c3d-1111-4222-8333-444455556666"
SCENE_ASK = "Deploy 482 once CI is green."
SCENE_REPLY = "CI is green. Deploying."
SCENE_DONE = "Deployed."
SCENE_CMDS = ("gh pr checks 482", "scripts/restart --wait")


def _iso(second: int) -> str:
    return f"2026-12-25T10:00:{second:02d}Z"


def _claude_scene() -> list[dict]:
    """One turn (ask, reply, two calls of which the second fails, last reply), then an injected record."""
    def result(tid: str, text: str, failed: bool) -> dict:
        return {"type": "tool_result", "tool_use_id": tid, "content": text, "is_error": failed}
    return [
        {"type": "user", "timestamp": _iso(0), "promptSource": "typed", "message": {"content": SCENE_ASK}},
        {"type": "assistant", "timestamp": _iso(1), "message": {"content": [
            {"type": "text", "text": SCENE_REPLY},
            {"type": "tool_use", "id": "toolu_1", "name": "Bash", "input": {"command": SCENE_CMDS[0]}},
            {"type": "tool_use", "id": "toolu_2", "name": "Bash", "input": {"command": SCENE_CMDS[1]}},
        ]}},
        {"type": "user", "timestamp": _iso(3), "message": {"content": [result("toolu_1", "all checks pass", False)]}},
        {"type": "user", "timestamp": _iso(9), "message": {"content": [result("toolu_2", "Exit code 1\nnot ready", True)]}},
        {"type": "assistant", "timestamp": _iso(10), "message": {"content": [{"type": "text", "text": SCENE_DONE}]}},
        {"type": "system", "subtype": "turn_duration", "timestamp": _iso(10), "durationMs": 10000},
        {"type": "user", "timestamp": _iso(20), "message": {"content": (
            "<task-notification>\n<task-id>b1</task-id>\n<status>completed</status>\n"
            "<summary>Re-arm the listener</summary>\n</task-notification>")}},
        {"type": "assistant", "timestamp": _iso(21), "message": {"content": [
            {"type": "tool_use", "id": "toolu_q", "name": "AskUserQuestion", "input": {"questions": [{"question": "Which host?"}]}},
        ]}},
    ]


def _codex_scene() -> list[dict]:
    def ev(second: int, payload: dict) -> dict:
        return {"type": "event_msg", "timestamp": _iso(second), "payload": payload}

    def item(second: int, body: dict) -> dict:
        return ev(second, {"type": "item_completed", "item": body})

    def resp(second: int, payload: dict) -> dict:
        return {"type": "response_item", "timestamp": _iso(second), "payload": payload}

    script = 'const r = await tools.exec_command({\n  cmd: "%s",\n  yield_time_ms: 1000,\n});\ntext(r.output);'
    return [
        {"type": "session_meta", "timestamp": _iso(0), "payload": {"id": SCENE_SID}},
        ev(0, {"type": "task_started", "turn_id": "t1"}),
        # The same text as a model input record and the injected context: neither is shown.
        resp(0, {"type": "message", "role": "user", "content": [{"type": "input_text", "text": "<environment_context>x</environment_context>"}]}),
        resp(0, {"type": "message", "role": "user", "content": [{"type": "input_text", "text": SCENE_ASK}]}),
        item(0, {"type": "UserMessage", "client_id": "c1", "content": [{"type": "text", "text": SCENE_ASK}]}),
        item(1, {"type": "AgentMessage", "phase": "commentary", "content": [{"type": "Text", "text": SCENE_REPLY}]}),
        resp(1, {"type": "custom_tool_call", "call_id": "call_1", "name": "exec", "input": script % SCENE_CMDS[0]}),
        resp(1, {"type": "function_call", "call_id": "call_2", "name": "exec_command",
                 "arguments": json.dumps({"cmd": SCENE_CMDS[1], "yield_time_ms": 1000})}),
        resp(3, {"type": "custom_tool_call_output", "call_id": "call_1", "output": [
            {"type": "input_text", "text": "Script completed\nWall time 0.3 seconds\nOutput:\n"}, {"type": "input_text", "text": "all checks pass"}]}),
        item(9, {"type": "CommandExecution", "command": ["/bin/zsh", "-lc", SCENE_CMDS[1]], "exit_code": 1}),
        resp(9, {"type": "function_call_output", "call_id": "call_2", "output": "Process exited with code 1\nOutput:\nnot ready"}),
        resp(10, {"type": "reasoning", "summary": [], "encrypted_content": "gAAAA"}),
        item(10, {"type": "AgentMessage", "phase": "final_answer", "content": [{"type": "Text", "text": SCENE_DONE}]}),
        ev(10, {"type": "task_complete", "turn_id": "t1", "duration_ms": 10000}),
        item(20, {"type": "UserMessage", "content": [{"type": "text", "text": "Agent notification: 1 new mailbox message(s) for Mars. Run `msg check`."}]}),
        resp(21, {"type": "function_call", "call_id": "call_q", "name": "request_user_input",
                  "arguments": json.dumps({"questions": [{"question": "Which host?"}]})}),
    ]


def _agy_scene() -> list[dict]:
    def rec(step: int, second: int, typ: str, source: str, **more: object) -> dict:
        return {"step_index": step, "source": source, "type": typ, "status": "DONE", "created_at": _iso(second), **more}
    note = ("The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n<SYSTEM_MESSAGE>\n"
            "[Message] timestamp=2026-12-25T10:00:20Z sender=conv/task-2 priority=MESSAGE_PRIORITY_HIGH "
            'content=Task id "conv/task-2" finished with result:\nCommand exited with code 0.\n</SYSTEM_MESSAGE>')
    return [
        rec(0, 0, "USER_INPUT", "USER_EXPLICIT", content=(
            f"<USER_REQUEST>\n{SCENE_ASK}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: x.\n"
            "</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nThe user changed setting `Model Selection`.\n</USER_SETTINGS_CHANGE>")),
        rec(1, 1, "PLANNER_RESPONSE", "MODEL", content=SCENE_REPLY, thinking="plan", tool_calls=[
            {"name": "run_command", "args": {"CommandLine": SCENE_CMDS[0], "WaitMs": 1000}},
            {"name": "run_command", "args": {"CommandLine": SCENE_CMDS[1]}},
        ]),
        rec(2, 3, "GENERIC", "MODEL", content="Created At: x\nCompleted At: y\nall checks pass"),
        {**rec(3, 9, "GENERIC", "MODEL", content="Created At: x\nCommand exited with code 1.\nnot ready"), "status": "ERROR", "error": "exit status 1"},
        rec(4, 10, "PLANNER_RESPONSE", "MODEL", content=SCENE_DONE),
        rec(5, 20, "SYSTEM_MESSAGE", "SYSTEM", content=note),
        rec(6, 21, "PLANNER_RESPONSE", "MODEL", tool_calls=[{"name": "ask_question", "args": {"Question": "Which host?"}}]),
    ]


def _write_scene(cli: str, tmp: Path) -> tuple[dict[str, str], Path, list[dict]]:
    """Write `cli`'s synthetic transcript where that CLI keeps it; returns (environment, file, records)."""
    if cli == "claude":
        env = {"CLAUDE_CONFIG_DIR": str(tmp / "claude")}
        path = tmp / "claude" / "projects" / "proj" / f"{SCENE_SID}.jsonl"
        records = _claude_scene()
    elif cli == "codex":
        env = {"CODEX_HOME": str(tmp / "codex")}
        path = tmp / "codex" / "sessions" / "2026" / "12" / "24" / f"rollout-2026-12-24T23-59-00-{SCENE_SID}.jsonl"
        records = _codex_scene()
    elif cli == "grok":
        env = {"GROK_HOME": str(tmp / "grok")}
        path = tmp / "grok" / "agent-host" / "projects" / "w" / "agent-transcripts" / SCENE_SID / f"{SCENE_SID}.jsonl"
        records = [{"role": "user", "message": {"content": [{"type": "text", "text": f"<user_query>\n{SCENE_ASK}\n</user_query>"}]}}]
    else:
        env = {"ANTIGRAVITY_APP_DATA_DIR": str(tmp / "agy")}
        path = tmp / "agy" / "brain" / SCENE_SID / ".system_generated" / "logs" / "transcript_full.jsonl"
        records = _agy_scene()
    path.parent.mkdir(parents=True)
    path.write_text("".join(json.dumps(r) + "\n" for r in records), encoding="utf-8")
    return env, path, records


# What each CLI's injected record becomes, and the names it gives its shell tool and its question tool.
# Grok's transcript has no results, turns or times: tests/test_chat_grok.py has its cases.
SCENE_PER_CLI = {
    "claude": {"notice": ("task_notification", "Background task finished", "Re-arm the listener"), "tools": ["Bash", "Bash"]},
    "codex": {"notice": ("wake", "Agent notification", "1 new mailbox message(s) for Mars. Run `msg check`."), "tools": ["exec", "exec_command"]},
    "agy": {"notice": ("task", "Background task finished", "Command exited with code 0."), "tools": ["run_command", "run_command"]},
}


class TestChatAdaptersTable(unittest.TestCase):
    """The same cases against every registered adapter, each with a synthetic transcript of its CLI."""

    def _events(self, cli: str, tmp: Path) -> tuple[list[dict], Path]:
        env, path, _ = _write_scene(cli, tmp)
        adapter = CHAT_ADAPTERS[cli]
        with mock.patch.dict(os.environ, env):
            found = adapter.find_transcript(SCENE_SID, None)
            self.assertEqual(found, path.resolve(), cli)
            self.assertTrue(found.is_relative_to(adapter.transcript_root().resolve()), cli)
            # Another session's id, an unsafe id and a file outside the root find nothing.
            self.assertIsNone(adapter.find_transcript("ffffffff-0000-4000-8000-000000000000", None), cli)
            self.assertIsNone(adapter.find_transcript("../" + SCENE_SID, None), cli)
            outside = tmp / "outside.jsonl"
            outside.write_text("{}\n", encoding="utf-8")
            self.assertIsNone(adapter.find_transcript(None, str(outside)), cli)
        return _parse_chat_lines(adapter.make_parser(), path.read_bytes()), path

    def test_scene_reads_the_same_for_every_cli(self) -> None:
        self.assertEqual(sorted([*SCENE_PER_CLI, "grok"]), sorted(CHAT_ADAPTERS), "every registered adapter is in the table")
        for cli, per in SCENE_PER_CLI.items():
            with self.subTest(cli=cli), tempfile.TemporaryDirectory() as tmp:
                events, _ = self._events(cli, Path(tmp))
                kinds = [e["kind"] for e in events]
                end = kinds.index("turn", 1)
                turn, after = events[:end + 1], events[end + 1:]
                calls = [e for e in turn if e["kind"] == "tool_call"]
                results = [e for e in turn if e["kind"] == "tool_result"]
                # One turn: it starts, the user asks, the CLI replies, calls twice, gets both results, ends.
                self.assertEqual(
                    [(e["kind"], e.get("state") or e.get("text") or e.get("name")) for e in turn],
                    [("turn", "start"), ("user", SCENE_ASK), ("assistant", SCENE_REPLY),
                     ("tool_call", per["tools"][0]), ("tool_call", per["tools"][1]),
                     ("tool_result", None), ("tool_result", None), ("assistant", SCENE_DONE), ("turn", "end")],
                )
                # A call says what it runs in one line, and opens to the command itself.
                self.assertEqual([c["summary"] for c in calls], list(SCENE_CMDS))
                self.assertEqual(calls[0]["input"] if cli != "agy" else calls[1]["input"], SCENE_CMDS[0 if cli != "agy" else 1])
                self.assertEqual([c["waiting"] for c in calls], [False, False])
                # Each result belongs to its call; the failure carries its exit code.
                self.assertEqual([r["tool_use_id"] for r in results], [c["id"] for c in calls])
                self.assertEqual(len({c["id"] for c in calls}), 2)
                self.assertEqual([(r["is_error"], r["exit"]) for r in results], [(False, None), (True, 1)])
                self.assertIn("all checks pass", results[0]["content"])
                self.assertIn("not ready", results[1]["content"])
                # Times are seconds since the epoch, in the order written.
                stamps = [e["ts"] for e in events]
                self.assertTrue(all(isinstance(t, float) for t in stamps), cli)
                self.assertEqual(stamps, sorted(stamps))
                self.assertEqual(results[1]["ts"] - calls[1]["ts"], 8.0)
                # The injected record is a notice, never a user bubble; the question waits for the user.
                self.assertEqual([e["text"] for e in events if e["kind"] == "user"], [SCENE_ASK])
                notices = [e for e in after if e["kind"] == "notice"]
                self.assertEqual([(n["notice_kind"], n["label"], n["summary"]) for n in notices], [per["notice"]])
                self.assertTrue(notices[0]["detail"])
                asks = [e for e in after if e["kind"] == "tool_call"]
                self.assertEqual([(a["waiting"], a["summary"]) for a in asks], [(True, "Which host?")])
                pending: set[str] = set()
                _update_pending_questions(pending, events)
                self.assertEqual(pending, {asks[0]["id"]})
                # Every event is JSON, as the bridge sends it.
                self.assertEqual(json.loads(json.dumps(events)), events)

    def test_a_symlinked_root_or_parent_is_still_the_cli_s_root(self) -> None:
        # A host may link a CLI's transcript directory, or the directory above it, into shared storage.
        # The transcript's real path is then elsewhere, and it is still found and read: transcripts are
        # confined to where the root really is.
        for cli, adapter in CHAT_ADAPTERS.items():
            with self.subTest(cli=cli), tempfile.TemporaryDirectory() as tmp:
                base = Path(tmp)
                env, path, _ = _write_scene(cli, base / "real")
                (var, real_dir), = env.items()
                root_name = path.relative_to(real_dir).parts[0]  # projects, sessions, brain
                linked_root = base / "linked-root"
                linked_root.mkdir()
                (linked_root / root_name).symlink_to(Path(real_dir) / root_name)
                linked_parent = base / "linked-parent"
                linked_parent.symlink_to(real_dir)
                for where in (linked_root, linked_parent):
                    with mock.patch.dict(os.environ, {var: str(where)}):
                        found = adapter.find_transcript(SCENE_SID, None)
                        self.assertEqual(found, path.resolve(), where.name)
                        root_real = adapter.transcript_root().resolve(strict=True)
                        key, _, data, _, _ = _read_transcript_slice(found, root_real, 0, initial=True)
                        self.assertIsNotNone(key, where.name)
                        self.assertEqual(data, path.read_bytes(), where.name)

    def test_a_tail_read_in_pieces_reads_the_same(self) -> None:
        # The bridge feeds one parser the file as it grows: record by record gives what one read gives.
        for cli in SCENE_PER_CLI:
            with self.subTest(cli=cli), tempfile.TemporaryDirectory() as tmp:
                whole, path = self._events(cli, Path(tmp))
                parser = CHAT_ADAPTERS[cli].make_parser()
                pieces: list[dict] = []
                for line in path.read_bytes().splitlines(keepends=True):
                    pieces.extend(_parse_chat_lines(parser, line))
                self.assertEqual(pieces, whole)
                # Records of no known kind, and values of the wrong type, are skipped without an error.
                fresh = CHAT_ADAPTERS[cli].make_parser()
                for junk in ({}, {"type": "unknown"}, {"type": None, "payload": 3, "message": 4, "step_index": "x"},
                             {"type": "event_msg", "payload": {"type": "item_completed", "item": 5}},
                             {"type": "PLANNER_RESPONSE", "tool_calls": "no", "step_index": True}):
                    self.assertIsInstance(fresh.feed(junk), list)

    def test_codex_specifics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env, path, _ = _write_scene("codex", Path(tmp))
            with mock.patch.dict(os.environ, env):
                # The session row's path is taken when it is this thread's rollout inside the root.
                self.assertEqual(codex_find_transcript(SCENE_SID, str(path)), path.resolve())
                self.assertEqual(codex_find_transcript(None, str(path)), path.resolve())
                other = path.with_name("rollout-2026-12-24T23-59-00-ffffffff-0000-4000-8000-000000000000.jsonl")
                other.write_text("{}\n", encoding="utf-8")
                self.assertEqual(codex_find_transcript(SCENE_SID, str(other)), path.resolve())
                link = path.parent / f"rollout-x-{'e' * 8}.jsonl"
                (Path(tmp) / "secret.jsonl").write_text("{}\n", encoding="utf-8")
                link.symlink_to(Path(tmp) / "secret.jsonl")
                self.assertIsNone(codex_find_transcript("e" * 8, None))
        ts = _iso(0)
        # A script that runs several commands names the first and counts the rest.
        ev = codex_parse_record({"type": "response_item", "timestamp": ts, "payload": {
            "type": "custom_tool_call", "call_id": "c", "name": "exec",
            "input": 'await tools.exec_command({cmd: "ls \\"a b\\""});\nawait tools.exec_command({cmd: "pwd"});'}})
        self.assertEqual(ev[0]["summary"], 'ls "a b" (+1 more)')
        self.assertIn("pwd", ev[0]["input"])
        # An interrupted turn: the notice, then the end of the turn.
        ev = codex_parse_record({"type": "event_msg", "timestamp": ts, "payload": {"type": "turn_aborted", "reason": "interrupted"}})
        self.assertEqual([(e["kind"], e.get("notice_kind") or e.get("state")) for e in ev], [("notice", "interrupted"), ("turn", "end")])
        ev = codex_parse_record({"type": "event_msg", "timestamp": ts, "payload": {
            "type": "item_completed", "item": {"type": "HookPrompt", "content": [{"type": "text", "text": "Stop hook: run msg check"}]}}})
        self.assertEqual((ev[0]["notice_kind"], ev[0]["label"], ev[0]["summary"]), ("hook", "Hook", "Stop hook: run msg check"))
        # A call or a result without its id cannot be paired and is left out.
        self.assertEqual(codex_parse_record({"type": "response_item", "payload": {"type": "function_call", "name": "x"}}), [])
        self.assertEqual(codex_parse_record({"type": "response_item", "payload": {"type": "function_call_output", "output": "x"}}), [])

    def test_agy_specifics(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            env, path, _ = _write_scene("agy", Path(tmp))
            with mock.patch.dict(os.environ, env):
                # The compact file serves when the full one is missing.
                compact = path.with_name("transcript.jsonl")
                compact.write_text("{}\n", encoding="utf-8")
                self.assertEqual(agy_find_transcript(SCENE_SID, None), path.resolve())
                path.unlink()
                self.assertEqual(agy_find_transcript(SCENE_SID, None), compact.resolve())

        # A host may keep `~/.gemini/<product>/brain` as a symlink to shared storage: the transcript is
        # then outside `~/.gemini`, and is still the member's (the root is the brain the link points to).
        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "home"
            shared = Path(tmp) / "state" / "brain"
            logs = shared / SCENE_SID / ".system_generated" / "logs"
            logs.mkdir(parents=True)
            (home / ".gemini" / "antigravity-cli").mkdir(parents=True)
            (home / ".gemini" / "antigravity-cli" / "brain").symlink_to(shared)
            full = logs / "transcript_full.jsonl"
            full.write_text("{}\n", encoding="utf-8")
            outside = Path(tmp) / "elsewhere.jsonl"
            outside.write_text("{}\n", encoding="utf-8")
            (shared / "other" / ".system_generated" / "logs").mkdir(parents=True)
            (shared / "other" / ".system_generated" / "logs" / "transcript_full.jsonl").symlink_to(outside)
            env = {k: v for k, v in os.environ.items() if k != "ANTIGRAVITY_APP_DATA_DIR"}
            with mock.patch.dict(os.environ, env, clear=True), mock.patch("pathlib.Path.home", return_value=home):
                root = CHAT_ADAPTERS["agy"].transcript_root()
                self.assertEqual(root, home / ".gemini" / "antigravity-cli" / "brain")
                found = agy_find_transcript(SCENE_SID, None)
                self.assertEqual(found, full.resolve())
                # What the bridge reads with: the file is inside the resolved root.
                self.assertTrue(found.is_relative_to(root.resolve(strict=True)))
                key, _, data, _, _ = _read_transcript_slice(found, root.resolve(strict=True), 0, initial=True)
                self.assertIsNotNone(key)
                self.assertEqual(data, b"{}\n")
                # A transcript that itself links out of the brain is still refused.
                self.assertIsNone(agy_find_transcript("other", None))
                # Without any brain directory there is no transcript, and no error.
            with mock.patch.dict(os.environ, env, clear=True), mock.patch("pathlib.Path.home", return_value=Path(tmp) / "nobody"):
                self.assertIsNone(agy_find_transcript(SCENE_SID, None))

        def rec(step: int, typ: str, **more: object) -> dict:
            return {"step_index": step, "type": typ, "status": "DONE", "created_at": _iso(step), **more}
        parser = CHAT_ADAPTERS["agy"].make_parser()
        # A message typed into the CLI, as a member's log holds it: the request with metadata after it.
        typed = parser.feed({"step_index": 21496, "type": "USER_INPUT", "status": "DONE", "source": "USER_EXPLICIT",
                             "created_at": "2026-12-26T07:47:43Z",
                             "content": "<USER_REQUEST>\nStatus?\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nThe current local time is: 2026-12-26.\n</ADDITIONAL_METADATA>"})
        self.assertEqual([(e["kind"], e.get("text")) for e in typed if e["kind"] == "user"], [("user", "Status?")])
        parser = CHAT_ADAPTERS["agy"].make_parser()
        # Calls have no id: they are numbered from their step, and results are paired by position.
        calls = parser.feed(rec(7, "PLANNER_RESPONSE", tool_calls=[
            {"name": "read_file", "args": {"Path": "\"a.md\""}}, {"name": "read_file", "args": {"Path": "b.md"}}, {"name": "read_file", "args": {"Path": "c.md"}}]))
        self.assertEqual([(c["id"], c["summary"]) for c in calls], [("agy-7-0", "a.md"), ("agy-7-1", "b.md"), ("agy-7-2", "c.md")])
        self.assertEqual(parser.feed(rec(8, "GENERIC", content="one"))[0]["tool_use_id"], "agy-7-0")
        # A restart skips the calls that did not run: the next result is not given to them.
        restart = parser.feed(rec(11, "USER_INPUT", content="Your session was restarted."))
        self.assertEqual([(e["kind"], e.get("text")) for e in restart], [("turn", None), ("user", "Your session was restarted.")])
        self.assertEqual(parser.feed(rec(12, "GENERIC", content="late")), [])
        # A new parser starts without pairing state, as after the file is read again.
        self.assertEqual(CHAT_ADAPTERS["agy"].make_parser().feed(rec(8, "GENERIC", content="one")), [])
        # A reply with calls does not end the turn; one without does.
        self.assertNotIn("turn", [e["kind"] for e in calls])
        self.assertEqual([e["kind"] for e in parser.feed(rec(13, "PLANNER_RESPONSE", content="done"))], ["assistant", "turn"])
        # The other injected records.
        wrap = "The following is a <SYSTEM_MESSAGE> not actually sent by the user.\n\n<SYSTEM_MESSAGE>\n%s\n</SYSTEM_MESSAGE>"
        for body, want in (
            ("The following system message was injected by a SessionStart hook:\nTeam mailbox: you are Saturn.", ("hook", "Session start", "Team mailbox: you are Saturn.")),
            ("Stop hook blocked termination: 1 unread message(s)", ("hook", "Stop hook", "1 unread message(s)")),
            ("[Message] timestamp=x sender=other-conv priority=P content=Report: done", ("message", "Agent message", "Report: done")),
            ("Something else", ("system", "System message", "Something else")),
        ):
            got = parser.feed(rec(20, "SYSTEM_MESSAGE", content=wrap % body))
            self.assertEqual([(e["kind"], e.get("notice_kind"), e.get("label"), e.get("summary")) for e in got],
                             [("turn", None, None, None), ("notice", *want)])
        got = parser.feed(rec(30, "CHECKPOINT", content="# Resuming from a compaction"))
        self.assertEqual((got[0]["kind"], got[0]["notice_kind"], got[0]["label"]), ("notice", "compaction", "Context compacted"))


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

        # Codex, agy and Grok have an adapter too; a CLI without one and None return None.
        for name, cli in (("B", "codex"), ("C", "agy"), ("G", "grok")):
            got = self._bare_bridge({"name": name, "cli": cli, "host": None}, None)._chat_target(name)
            assert got is not None
            self.assertEqual((got[0].cli, got[1], got[2]), (cli, None, None))
        self.assertIsNone(self._bare_bridge({"name": "E", "cli": "script", "host": None}, None)._chat_target("E"))
        # A member on another host: its transcript is there, so its host is told, and no path of it here.
        far = {"name": "D", "topic": "alpha", "cli": "claude", "host": "box"}
        got = self._bare_bridge(far, {"session_id": "s1", "transcript_path": "/x/s1.jsonl"})._chat_target("D")
        self.assertEqual(got, (CLAUDE_CHAT_ADAPTER, None, None, ("alpha", "box")))
        self.assertIsNone(self._bare_bridge({**far, "cli": "script"}, None)._chat_target("D"))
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
            self.assertEqual(len(_parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data)), 1)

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
            evs = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data3)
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
            self.assertEqual(_parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data)[0]["text"], "before")

            with f.open("a", encoding="utf-8") as fh:
                fh.write(big_line + normal2)
            key2, off2, data2, skipped2, skipping2 = _read_transcript_slice(f, root_real, off, initial=False)
            self.assertEqual(key2, key)
            self.assertEqual(off2, f.stat().st_size)
            self.assertEqual(skipped2, 0)
            self.assertFalse(skipping2)
            evs = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data2)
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
            evs_i = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data_i)
            self.assertEqual([e["text"] for e in evs_i], ["tail-after"])

            # Initial tail with a smaller chunk size still lands inside big_line and recovers tail_after.
            _, off_i2, data_i2, skipped_i2, skipping_i2 = _read_transcript_slice(
                f_init, root_real, 0, tail_bytes=64 * 1024, initial=True,
            )
            self.assertEqual(off_i2, f_init.stat().st_size)
            self.assertEqual(skipped_i2, 0)
            self.assertFalse(skipping_i2)
            # First read starts inside big_line (last 64 KiB contains only the end of big_line + tail_after).
            evs_i2 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data_i2)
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
            evs_h2 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data_h2)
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
            evs_s3 = _parse_chat_lines(CLAUDE_CHAT_ADAPTER.make_parser(), data_s3)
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

    def test_tail_chat_sends_the_context_when_it_changes(self) -> None:
        def reply(read: int) -> str:
            return json.dumps({"type": "assistant", "message": {"model": "claude-opus-5-6", "content": [], "usage": {
                "input_tokens": 0, "cache_read_input_tokens": read}}}) + "\n"

        with tempfile.TemporaryDirectory() as tmp:
            proj = Path(tmp) / "claude" / "projects" / "p"
            proj.mkdir(parents=True)
            tfile = proj / "sess1.jsonl"
            tfile.write_text(reply(400000), encoding="utf-8")
            bridge = self._bare_bridge({"name": "Alpha", "cli": "claude", "host": None},
                                       {"session_id": "sess1", "transcript_path": str(tfile)})
            ws, stop = FakeWS(), threading.Event()

            def seen(ms: list[dict]) -> list:
                return [m["chat"]["context"]["tokens"] for m in ms if m.get("chat", {}).get("context")]

            with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(Path(tmp) / "claude")}):
                th = threading.Thread(target=bridge._tail_chat, args=(ws, stop, "Alpha", CLAUDE_CHAT_ADAPTER, "sess1", str(tfile)),
                                      kwargs={"poll_s": 0.03}, daemon=True)
                th.start()
                try:
                    self.assertEqual(seen(ws.wait_for(lambda ms: len(seen(ms)) >= 1)), [400000])
                    # A record that is no chat event still moves the meter; the same fill is not sent again.
                    with tfile.open("a", encoding="utf-8") as fh:
                        fh.write(reply(400000) + reply(850000))
                    self.assertEqual(seen(ws.wait_for(lambda ms: len(seen(ms)) >= 2)), [400000, 850000])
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

    def _first_frame(self, tfile: Path, cfg_dir: Path) -> list[dict]:
        """The events of the first chat frame a card receives for `tfile`."""
        bridge = self._bare_bridge(
            {"name": "Alpha", "cli": "claude", "host": None},
            {"session_id": tfile.stem, "transcript_path": str(tfile)},
        )
        ws = FakeWS()
        stop = threading.Event()
        with mock.patch.dict(os.environ, {"CLAUDE_CONFIG_DIR": str(cfg_dir)}):
            th = threading.Thread(
                target=bridge._tail_chat,
                args=(ws, stop, "Alpha", CLAUDE_CHAT_ADAPTER, tfile.stem, str(tfile)),
                kwargs={"poll_s": 0.03},
                daemon=True,
            )
            th.start()
            try:
                msgs = ws.wait_for(lambda ms: any(m.get("chat", {}).get("reset") for m in ms), timeout=10.0)
            finally:
                stop.set()
                th.join(5)
        frames = [m["chat"] for m in msgs if m.get("chat", {}).get("reset")]
        self.assertEqual(len(frames), 1)
        return frames[0]["events"]

    def test_history_is_counted_in_events_not_bytes(self) -> None:
        # Records that are no chat event (a CLI's request logs) can fill the last 256 kB of a
        # transcript alone. A card opened then must still get the conversation before them.
        noise = json.dumps({"type": "api-request-blob", "blob": "x" * 60_000}) + "\n"
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "claude"
            proj = cfg_dir / "projects" / "p"
            proj.mkdir(parents=True)

            def text(i: int) -> str:
                return json.dumps({"type": "assistant", "message": {"content": f"reply {i}"}}) + "\n"

            # 1. 200 replies, then 600 kB of noise: the last 80 replies are the history.
            tfile = proj / "sess_noise.jsonl"
            tfile.write_text("".join(text(i) for i in range(200)) + noise * 10, encoding="utf-8")
            self.assertGreater(len(noise) * 10, 2 * CHAT_TAIL_BYTES)
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events], [f"reply {i}" for i in range(120, 200)])

            # 2. Noise between the replies: the window grows until it holds 80 events, no further.
            tfile = proj / "sess_mixed.jsonl"
            tfile.write_text("".join(text(i) + noise for i in range(300)), encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events], [f"reply {i}" for i in range(220, 300)])

            # 3. A file with fewer events than the history holds: all of them, from its start.
            tfile = proj / "sess_short.jsonl"
            tfile.write_text(text(0) + noise * 8 + text(1), encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events], ["reply 0", "reply 1"])

            # 4. The search stops at its limit: what is further back than that is not read.
            tfile = proj / "sess_deep.jsonl"
            tfile.write_text(text(0) + noise * (CHAT_HISTORY_BYTES_MAX // len(noise) + 2) + text(1), encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events], ["reply 1"])

            # 5. The usual case is read once: 80 events in the last 256 kB.
            tfile = proj / "sess_plain.jsonl"
            tfile.write_text("".join(text(i) for i in range(5000)), encoding="utf-8")
            self.assertGreater(tfile.stat().st_size, CHAT_TAIL_BYTES // 2)
            with mock.patch("dasteam.managed.bridge._read_transcript_slice", wraps=_read_transcript_slice) as reads:
                events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events], [f"reply {i}" for i in range(4920, 5000)])
            self.assertEqual(sum(1 for c in reads.call_args_list
                                 if c.kwargs.get("initial") and c.kwargs.get("tail_bytes") == CHAT_TAIL_BYTES), 1)

    def test_history_keeps_the_last_typed_prompt(self) -> None:
        # A long turn writes more events than the history holds: the prompt it answers comes with it
        # still, or the page has neither its bubble nor the pinned bar.
        def reply(i: int) -> str:
            return json.dumps({"type": "assistant", "timestamp": f"2026-01-01T01:{i // 60:02}:{i % 60:02}Z",
                               "message": {"content": f"reply {i}"}}) + "\n"

        def prompt(text: str, at: str, **more) -> str:
            return json.dumps({"type": "user", "timestamp": at, "message": {"content": text}, **more}) + "\n"

        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "claude"
            proj = cfg_dir / "projects" / "p"
            proj.mkdir(parents=True)
            tfile = proj / "sess_turn.jsonl"
            tfile.write_text(prompt("an older one", "2026-01-01T00:00:00Z") + prompt("do it all", "2026-01-01T00:00:01Z")
                             + "".join(reply(i) for i in range(200)), encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([(e["kind"], e.get("text") or e.get("label")) for e in events[:3]],
                             [("user", "do it all"), ("notice", "Earlier steps not shown"), ("assistant", "reply 120")])
            self.assertEqual(len(events), 82)

            # A prompt within the history is shown where it is, once.
            tfile = proj / "sess_near.jsonl"
            tfile.write_text("".join(reply(i) for i in range(200)) + prompt("just now", "2026-01-01T02:00:00Z"),
                             encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events if e["kind"] == "user"], ["just now"])
            self.assertEqual(len(events), 80)

            # A compaction's summary is a user record that nobody typed: the prompt before it is the last.
            tfile = proj / "sess_compact.jsonl"
            tfile.write_text(prompt("do it all", "2026-01-01T00:00:01Z") + "".join(reply(i) for i in range(100))
                             + prompt("This session is being continued.", "2026-01-01T01:02:00Z", isCompactSummary=True)
                             + "".join(reply(i) for i in range(130, 150)), encoding="utf-8")
            events = self._first_frame(tfile, cfg_dir)
            self.assertEqual([e["text"] for e in events if e["kind"] == "user"], ["do it all"])
            self.assertEqual([e.get("notice_kind") for e in events if e["kind"] == "notice" and e.get("notice_kind")],
                             ["compaction"])

    def test_the_look_back_for_the_last_prompt_has_a_limit(self) -> None:
        def prompt(text: str) -> str:
            return json.dumps({"type": "user", "message": {"content": text}}) + "\n"

        noise = json.dumps({"type": "api-request-blob", "blob": "x" * 1_000_000}) + "\n"
        reply = json.dumps({"type": "assistant", "message": {"content": "reply"}}) + "\n"
        limit = 32 * 1024 * 1024
        with tempfile.TemporaryDirectory() as tmp:
            cfg_dir = Path(tmp) / "claude"
            proj = cfg_dir / "projects" / "p"
            proj.mkdir(parents=True)
            # Further back than the history is read, and within the limit.
            tfile = proj / "sess_within.jsonl"
            tfile.write_text(prompt("found") + noise * (limit // len(noise) - 1) + reply, encoding="utf-8")
            self.assertTrue(CHAT_HISTORY_BYTES_MAX < tfile.stat().st_size < limit)
            self.assertEqual([e.get("text") for e in self._first_frame(tfile, cfg_dir)], ["found", None, "reply"])
            tfile = proj / "sess_beyond.jsonl"
            tfile.write_text(prompt("too far") + noise * (limit // len(noise) + 1) + reply, encoding="utf-8")
            self.assertGreater(tfile.stat().st_size, limit)
            self.assertEqual([e.get("text") for e in self._first_frame(tfile, cfg_dir)], ["reply"])

    def test_a_transcript_is_read_in_bounded_chunks(self) -> None:
        line = json.dumps({"type": "user", "message": {"content": "x" * 1000}}) + "\n"
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            tfile = root / "s.jsonl"
            tfile.write_text(line * (4 * CHAT_TAIL_BYTES // len(line)), encoding="utf-8")
            with mock.patch("dasteam.managed.bridge.os.read", wraps=os.read) as reads:
                data = _read_transcript_slice(tfile, root, 0, initial=True, tail_bytes=8 * CHAT_TAIL_BYTES)[2]
            self.assertEqual(data, tfile.read_bytes())
            self.assertEqual(max(c.args[1] for c in reads.call_args_list), CHAT_TAIL_BYTES)

    def test_the_look_back_stays_inside_the_transcript_root(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve() / "projects"
            root.mkdir()
            outside = root.parent / "outside.jsonl"
            outside.write_text(json.dumps({"type": "user", "message": {"content": "secret"}}) + "\n", encoding="utf-8")
            (root / "link.jsonl").symlink_to(outside)
            inside = root / "inside.jsonl"
            inside.write_text(json.dumps({"type": "user", "message": {"content": "mine"}}) + "\n", encoding="utf-8")
            self.assertEqual((_last_prompt(CLAUDE_CHAT_ADAPTER, inside, root) or {}).get("text"), "mine")
            for target in (outside, root / "link.jsonl"):
                self.assertIsNone(_last_prompt(CLAUDE_CHAT_ADAPTER, target, root))

    def test_chat_mail_rows(self) -> None:
        def msg(mid: int, sender: str, to: list[str], *, thread: int | None = None, acks: list[str] = (), cc: list[str] = (),
                body: str = "b", task: int | None = None) -> dict:
            return {"id": mid, "sender": sender.lower(), "sender_disp": sender, "to": list(to), "cc": list(cc), "skipped": [],
                    "kind": "note", "subject": f"s{mid}", "body": body, "created_at": 1000.0 + mid, "thread_id": thread or mid,
                    "task_id": task, "acks": [{"agent": a, "acked_at": 1.0, "note": "n"} for a in acks]}

        rows = _chat_mail_rows([
            msg(1, "Venus", ["Mars"], task=7),                       # answered by 3
            msg(2, "Venus", ["Mars", "Neptune"], acks=["Neptune"]),  # another member's ack is not Mars's
            msg(3, "Mars", ["Venus"], thread=1),                     # went out; answered by 6
            msg(4, "Venus", ["Neptune"], cc=["mars"], acks=["Mars"], body="x" * (CHAT_MAIL_BODY_MAX + 5)),
            msg(5, "Mars", ["Venus", "Neptune"], acks=["Neptune"]),
            msg(6, "Venus", ["Mars"], thread=1),
            msg(7, "Mars", ["Saturn"]),
            msg(8, "Venus", ["Neptune"]),                            # not Mars's mail: left out
        ], "Mars")
        self.assertEqual(
            [(r["id"], r["dir"], r["who"], r["state"], r["ref"], r["by"]) for r in rows],
            [
                (1, "in", ["Venus"], "answered", 3, []),
                (2, "in", ["Venus"], "waiting", None, []),
                (3, "out", ["Venus"], "answered", 6, []),
                (4, "in", ["Venus"], "acked", None, []),
                (5, "out", ["Venus", "Neptune"], "acked", None, ["Neptune"]),
                (6, "in", ["Venus"], "waiting", None, []),
                (7, "out", ["Saturn"], "", None, []),
            ],
        )
        self.assertEqual((rows[0]["task"], rows[0]["thread"], rows[0]["ts"]), (7, 1, 1001.0))
        # Both ends, whatever the direction: the sender, and everyone addressed (the member too, once).
        self.assertEqual([(r["from"], r["to"], r["from_team"]) for r in rows[:5]],
                         [("Venus", ["Mars"], None), ("Venus", ["Mars", "Neptune"], None), ("Mars", ["Venus"], None),
                          ("Venus", ["Neptune", "mars"], None), ("Mars", ["Venus", "Neptune"], None)])
        # A mail of another team names it; one of the member's own team does not.
        other = _chat_mail_rows([{**msg(9, "Nestor", ["Mars"]), "topic": "alpha", "origin_topic": "perf"},
                                 {**msg(10, "Venus", ["Mars"]), "topic": "alpha", "origin_topic": None}], "Mars")
        self.assertEqual([r["from_team"] for r in other], ["perf", None])
        self.assertEqual((len(rows[3]["body"]), rows[3]["body_cut"], rows[0]["body_cut"]), (CHAT_MAIL_BODY_MAX, True, False))
        json.dumps(rows)

    def test_tail_mail_reads_only_while_the_chat_view_is_open(self) -> None:
        calls: list[tuple[str, int]] = []
        box = {"msgs": [{"id": 1, "sender": "venus", "sender_disp": "Venus", "to": ["Alpha"], "cc": [], "kind": "note",
                         "subject": "s", "body": "b", "created_at": 5.0, "thread_id": 1, "task_id": None, "acks": []}]}

        class MailStore:
            def mail_of(self, *, agent: str, limit: int = 50) -> list[dict]:
                calls.append((agent, limit))
                if box.get("fail"):
                    raise OSError("store away")
                return [dict(m) for m in box["msgs"]]

        bridge = self._bare_bridge({"name": "Alpha", "cli": "claude", "host": None}, {"session_id": "s"})
        bridge.store = MailStore()
        ws = FakeWS()
        stop = threading.Event()
        wanted = threading.Event()
        th = threading.Thread(target=bridge._tail_mail, args=(ws, stop, wanted, "Alpha"), kwargs={"poll_s": 0.02}, daemon=True)
        th.start()
        try:
            time.sleep(0.15)
            self.assertEqual(calls, [])  # the chat view is not open: the store is not asked
            wanted.set()
            msgs = ws.wait_for(lambda ms: any("mail" in m.get("chat", {}) for m in ms))
            self.assertEqual([r["id"] for r in msgs[-1]["chat"]["mail"]], [1])
            self.assertEqual(calls[0], ("Alpha", CHAT_MAIL_LIMIT))
            time.sleep(0.15)
            self.assertEqual(len(ws.messages), 1)  # unchanged mail is not sent again
            box["fail"] = True  # a store that is away sends nothing and ends nothing
            time.sleep(0.1)
            box["fail"] = False
            box["msgs"][0]["acks"] = [{"agent": "Alpha", "acked_at": 6.0, "note": ""}]
            msgs = ws.wait_for(lambda ms: len(ms) == 2)
            self.assertEqual(msgs[-1]["chat"]["mail"][0]["state"], "acked")
            wanted.clear()
            time.sleep(0.1)
            seen = len(calls)
            time.sleep(0.15)
            self.assertEqual(len(calls), seen)  # closed again: no more reads
        finally:
            stop.set()
            th.join(2)
        self.assertFalse(th.is_alive())

    def test_update_pending_questions(self) -> None:
        pending: set[str] = set()
        _update_pending_questions(pending, [{"kind": "tool_call", "id": "a", "waiting": True}])
        self.assertEqual(pending, {"a"})
        _update_pending_questions(pending, [{"kind": "tool_result", "tool_use_id": "a"}])
        self.assertEqual(pending, set())


CHAT_JS = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const from = page.indexOf("const CHAT_WAIT_TEXT");
const to = page.indexOf("// A member's terminal card (docs/dashboard.md");
assert.ok(from > 0 && to > from, "the chat view's script block must be found in the page");
class Node {
  constructor(tag) {
    this.tag = tag; this.children = []; this.parentNode = null; this.hidden = false; this.disabled = false;
    this.textContent = ""; this.value = ""; this.title = ""; this.className = "";
    this.attrs = {}; this.on = {}; this.scrollTop = 0; this.scrollHeight = 100; this.clientHeight = 50;
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  removeAttribute(k) { delete this.attrs[k]; }
  append(...kids) { for (const k of kids) { if (!k) continue; k.parentNode = this; this.children.push(k); } }
  replaceChildren(...kids) { this.children = []; this.append(...kids.filter(Boolean)); }
  addEventListener(k, f) { this.on[k] = f; }
  focus() { this.focused = true; }
  querySelectorAll() { return []; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
  click() { this.on.click({ stopPropagation() {} }); }
  get shownText() { return this.hidden ? "" : [this.textContent, ...this.children.map(c => c.shownText)].filter(Boolean).join(" "); }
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
const cardGlyph = name => { const n = new Node("svg"); n.glyph = name; return n; };
const notes = [];
const termNote = (c, text, bad) => { c.note.textContent = text; notes.push([text, Boolean(bad)]); };
const termFit = c => { c.fitted = (c.fitted || 0) + 1; };
const stored = new Map();
const localStorage = {
  getItem: k => (stored.has(k) ? stored.get(k) : null),
  setItem: (k, v) => { stored.set(k, String(v)); },
  removeItem: k => { stored.delete(k); },
};
const timers = [];
const setTimeout = f => { timers.push(f); };
let intervals = 0;
const setInterval = () => ++intervals;
const clearInterval = () => {};
// Stub safe markdown helper to verify HTML is never emitted unsanitized.
let qMdReady = null;
const DOMPurify = undefined;
const questionMarkdownHtml = () => "";
// Speech input, for the composer's Mic: the page's own functions over a recogniser that the test drives.
const recs = [];
class FakeRec { constructor() { recs.push(this); } start() { this.on = true; } stop() { this.on = false; this.onend(); } abort() { this.on = false; } }
const window = { SpeechRecognition: FakeRec, isSecureContext: true };
const Q_PURIFY_OPTS = {};
// The page's requests, for the composer's prompt.md: the test puts a bridge here.
let fetch = null;
let snap = { token: "tok" };
const setSnap = s => { snap = s; };  // a new snapshot, as the page gets one
const speechFrom = page.indexOf("let speechLang = null"), speechTo = page.indexOf("async function termPost(");
assert.ok(speechFrom > 0 && speechTo > speechFrom, "the speech block must be found in the page");
// The terminal's rule for what is a file path, which the chat view's links use, and the file card they open.
const pathFrom = page.indexOf("const TERM_PATH_RE"), pathTo = page.indexOf("// Whether buffer row");
assert.ok(pathFrom > 0 && pathTo > pathFrom, "the terminal's path rule must be found in the page");
const opened = [];
let openFails = "";  // the bridge's refusal of the next file, when there is one
const asked = [];  // the message's time each file was asked with
const openFile = (c, path, at, opts) => { opened.push([c.name, path, at]); asked.push(opts.asOf); if (openFails) opts.onFail(new Error(openFails)); };
// The page's age format, which the pinned last prompt shows.
const ageFrom = page.indexOf("function age(s) {"), ageTo = page.indexOf("const gib =");
assert.ok(ageFrom > 0 && ageTo > ageFrom, "the page's age format must be found in the page");
// The pinned last prompt's observer: none (as in a browser without one) until its own test puts one here.
var IntersectionObserver;
const refFrom = page.indexOf("const FILE_MACHINE_RE"), refTo = page.indexOf("const MD_INLINE =");  // what a `#file=` link names
eval(page.slice(refFrom, refTo) + page.slice(ageFrom, ageTo) + page.slice(pathFrom, pathTo) + page.slice(speechFrom, speechTo) + page.slice(from, to) + "\nglobalThis.T = { termChatCtxLines, termChatPathParts, termChatPathTree, termChatFileTarget, termChatFileAnchors, termChatApply, termSetView, termChatSend, termChatClear, termChatMount, termChatTick, termChatDur, termChatElapsed, speechToggle, termHold, termViewKept, termPromptOpen, termPromptSave, termPromptPoll, termPromptReload, termPromptOverwrite, termPromptInsert, termPromptKeep, compactAsk, compactCancel, compactEntry, compactLine };");

const sent = [];
const viewTold = [];  // what each card told the bridge about its chat view
let clock = 1000000;  // seconds
// Each CLI's input capabilities as its adapter declares them: the page is given these, not the CLI's name.
const INPUT = JSON.parse(process.argv[2]);
const card = (name, cli = "claude") => {
  const c = {
    id: "t-" + name, name, cli, view: "terminal", chatAvailable: false, chatWaiting: false, chatStick: true,
    chatEvents: [], chatResults: Object.create(null), chatQueued: [],
    chatNow: () => clock * 1000,
    host: new Node("div"), note: new Node("div"), heard: new Node("div"), mic: new Node("button"),
    xt: { focus() { this.focused = true; }, paste(t) { c.ws.send(new TextEncoder().encode("\x1b[200~" + t + "\x1b[201~")); } },
    ws: { readyState: 1, send(buf) {
      const text = Buffer.from(buf).toString("utf8");
      if (text.startsWith('{"chat_view"')) viewTold.push([name, JSON.parse(text).chat_view]); else sent.push(text);
    } },
  };
  T.termChatMount(c);
  return c;
};
const find = (c, cls) => c.chatLog.all().filter(n => n.className.split(" ").includes(cls));

// Compact…: `/compact` by the composer's path, only between turns; until then a held message with Cancel.
{
  const PASTE = t => ["\x1b[200~" + t + "\x1b[201~", "\r"];
  const took = () => sent.splice(0);
  const rows = c => find(c, "tchat-queued").map(n => n.shownText);
  const c = card("Ada");
  assert.equal(T.compactEntry(c), null, "not offered without a chat view");
  T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
  assert.equal(T.compactEntry(c).textContent, "Compact…");
  assert.equal(T.compactEntry(Object.assign(Object.create(c), { asleep: true })), null, "not for an asleep member");
  // The transcript has not been read yet: whether a turn runs is not known, so nothing is typed.
  T.compactAsk(c, "");
  assert.deepEqual(took(), []);
  T.termChatApply(c, { reset: true, waiting: false, events: [{ kind: "turn", state: "start", ts: clock - 9 }, { kind: "turn", state: "end", ts: clock - 5 }] });
  assert.deepEqual(took(), [], "the turn's end must have lasted a moment");
  clock += 2; timers.splice(0).forEach(f => f());
  assert.deepEqual(took(), PASTE("/compact"));
  assert.deepEqual(rows(c), ["/compact Compacting…"]);
  assert.deepEqual([T.compactEntry(c).textContent, T.compactEntry(c).getAttribute("disabled")], ["Compacting…", "true"]);
  T.compactAsk(c, "twice");
  clock += 60; T.termChatTick(c);
  assert.deepEqual([took(), rows(c)], [[], ["/compact Compacting…"]], "one at a time, and a minute is not too long");
  // A compaction from before it (a history read again) is not its own; the one after it is.
  T.termChatApply(c, { events: [{ kind: "notice", notice_kind: "compaction", label: "Context compacted", ts: clock - 500 }] });
  assert.equal(rows(c).length, 1);
  T.termChatApply(c, { events: [{ kind: "notice", notice_kind: "compaction", label: "Context compacted", ts: clock }] });
  assert.deepEqual(rows(c), []);
  // Idle: at once, with the text as one line.
  T.compactAsk(c, "  the open\nPRs\x1b[31m ");
  assert.deepEqual(took(), PASTE("/compact the open PRs [31m"));
  assert.equal(T.compactLine("é".repeat(600)).length, 500);
  // Claude Code records the command itself, too.
  T.termChatApply(c, { events: [{ kind: "notice", notice_kind: "command", label: "/compact", summary: "the open PRs [31m", ts: clock }] });
  assert.deepEqual(rows(c), []);
  // In a turn: held, not kept over a reload, taken back by Cancel; no interrupt is sent.
  T.termChatApply(c, { events: [{ kind: "turn", state: "start", ts: clock }] });
  T.compactAsk(c, "x");
  assert.deepEqual(rows(c), ["/compact x Compacts when Ada's turn ends Cancel"]);
  assert.equal(stored.get("dasteam-chat-queued:t-Ada"), undefined);
  assert.equal(T.compactEntry(c).textContent, "Cancel compact");
  find(c, "tchat-queued")[0].all().find(n => n.textContent === "Cancel").click();
  assert.deepEqual([rows(c), took()], [[], []]);
  // The turn ends on a question: its Enter would answer it, so it waits on; then a new turn starts
  // within the moment, and it waits for that one too.
  T.compactAsk(c, "");
  T.termChatApply(c, { waiting: true, events: [{ kind: "turn", state: "end", ts: clock + 1 }] });
  clock += 5; timers.splice(0).forEach(f => f());
  assert.deepEqual(took(), []);
  T.termChatApply(c, { waiting: false });
  T.termChatApply(c, { events: [{ kind: "turn", state: "start", ts: clock }] });
  clock += 5; timers.splice(0).forEach(f => f());
  assert.deepEqual(took(), []);
  // The link drops and comes back: nothing is typed before the transcript has been read again.
  T.termChatClear(c);
  T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
  clock += 5; timers.splice(0).forEach(f => f());
  assert.deepEqual(took(), []);
  T.termChatApply(c, { reset: true, waiting: false, events: [{ kind: "turn", state: "end", ts: clock }] });
  clock += 5; timers.splice(0).forEach(f => f());
  assert.deepEqual(took(), PASTE("/compact"));
  // In the terminal view the card's note says what it waits for.
  const v = card("Ben");
  T.termChatApply(v, { available: true, cli: "codex", input: INPUT.codex });
  T.termChatApply(v, { reset: true, waiting: false, events: [{ kind: "turn", state: "start", ts: clock }] });
  T.termSetView(v, "terminal");
  T.compactAsk(v, "Codex takes no text");
  assert.equal(v.note.textContent, "Compacts when Ben's turn ends");
  assert.equal(v.chatQueued[0].text, "/compact");
  T.compactCancel(v);
  assert.equal(v.note.textContent, "");
  sent.length = timers.length = viewTold.length = notes.length = 0;
  stored.clear();
  clock = 1000000;
}

// The last prompt, pinned at the top of the transcript: the first two lines of the latest message a
// person typed, while that message's own bubble is out of the transcript's viewport.
{
  const watches = [];
  IntersectionObserver = class {
    constructor(f, opts) { this.f = f; this.root = opts.root; this.seen = []; watches.push(this); }
    observe(n) { this.seen.push(n); }
    disconnect() { this.off = true; }
    say(inView) { this.f([{ target: this.seen[0], isIntersecting: inView }]); }
  };
  const live = () => watches.filter(w => !w.off);
  const p = card("Pin");
  T.termChatApply(p, { available: true, cli: "claude", input: INPUT.claude });
  const bar = p.chatCtx;
  const lines = () => bar.hidden ? null : p.chatCtxText.children.map(n => n.textContent);
  const bubbles = () => find(p, "tchat-user");
  // It is a button over the transcript, not an item of it, so it does not scroll away; hidden at first.
  assert.deepEqual([bar.tag, bar.getAttribute("type"), bar.title, bar.hidden], ["button", "button", "Go to this prompt", true]);
  assert.equal(bar.parentNode, p.chatLog.parentNode);
  assert.equal(p.chatLog.all().includes(bar), false);
  // No prompt in the transcript: no bar, and nothing is watched.
  T.termChatApply(p, { reset: true, waiting: false, events: [{ kind: "assistant", text: "Hello.", ts: clock - 900 }] });
  assert.deepEqual([bar.hidden, live().length], [true, 0]);
  // A prompt of several lines: its bubble is watched in the transcript's own viewport, by one observer.
  T.termChatApply(p, { events: [
    { kind: "user", text: "## Fix the **queue** tick\n\nIt is `slow`, see [the log](https://x.test/a_b) of __init__.py and *.py.\nA third line.", ts: clock - 720 },
    { kind: "assistant", text: "On it.", ts: clock - 700 }] });
  assert.equal(live().length, 1);
  assert.deepEqual([live()[0].root === p.chatLog, live()[0].seen.length, live()[0].seen[0] === bubbles()[0]], [true, 1, true]);
  // In view (and until the observer has spoken): no bar, so the prompt is never shown twice.
  assert.equal(bar.hidden, true);
  live()[0].say(true);
  assert.equal(bar.hidden, true);
  // Out of view: its first two lines, the Markdown marks left out, and its age in the page's format.
  const before = [p.chatLog.scrollTop, p.chatStick];
  live()[0].say(false);
  assert.deepEqual(lines(), ["Fix the queue tick", "It is slow, see the log of __init__.py and *.py."]);
  assert.deepEqual(p.chatCtxText.children.map(n => n.className), ["tchat-ctx-line", "tchat-ctx-line"]);
  assert.equal(p.chatCtxAgeEl.textContent, "12m");
  assert.deepEqual([p.chatLog.scrollTop, p.chatStick], before, "the bar comes without moving the transcript");
  // The age keeps counting, on the chat view's timer.
  clock += 60;
  T.termChatTick(p);
  assert.equal(p.chatCtxAgeEl.textContent, "13m");
  clock -= 60;
  // Back in view: it leaves.
  live()[0].say(true);
  assert.equal(lines(), null);
  live()[0].say(false);
  // A later notice, a later mail and a message still queued are not the last prompt. A transcript drawn
  // again (the mail) keeps the bar up, with one observer on the prompt's new bubble.
  T.termChatApply(p, { events: [{ kind: "notice", notice_kind: "task_notification", label: "Background task finished", summary: "Re-arm the listener", ts: clock - 300 }] });
  T.termChatApply(p, { mail: [{ id: 61, dir: "in", who: ["Venus"], kind: "request", subject: "A later mail", body: "b", ts: clock - 200, state: "waiting", ref: null, by: [] }] });
  assert.equal(find(p, "tchat-mail").length, 1);
  T.termChatApply(p, { events: [{ kind: "turn", state: "start", ts: clock - 100 }, { kind: "assistant", text: "Working on it.", ts: clock - 100 }] });
  p.chatInput.value = "Queued behind the turn";
  T.termChatSend(p);
  assert.equal(p.chatQueued.length, 1);
  assert.deepEqual(lines(), ["Fix the queue tick", "It is slow, see the log of __init__.py and *.py."]);
  assert.deepEqual([live().length, live()[0].seen[0] === bubbles()[0]], [1, true]);
  // An older prompt that arrives later (history) does not replace it: the last prompt is by time.
  T.termChatApply(p, { events: [{ kind: "user", text: "An old one", ts: clock - 5000 }] });
  assert.deepEqual(lines(), ["Fix the queue tick", "It is slow, see the log of __init__.py and *.py."]);
  assert.equal(live()[0].seen[0], bubbles()[0]);
  // A newer prompt does, once its own bubble is out of view; one line shows as one line.
  T.termChatApply(p, { events: [{ kind: "user", text: "Queued behind the turn", ts: clock - 5 }] });
  assert.equal(p.chatQueued.length, 0);
  assert.deepEqual([bar.hidden, live().length, live()[0].seen[0] === bubbles()[2]], [true, 1, true]);
  live()[0].say(false);
  assert.deepEqual(lines(), ["Queued behind the turn"]);
  assert.equal(p.chatCtxAgeEl.textContent, "5s");
  // A click (a button: Enter too) scrolls the transcript to the prompt's bubble and flashes it once.
  const bubble = bubbles()[2];
  bubble.getBoundingClientRect = () => ({ top: -340 });
  p.chatLog.getBoundingClientRect = () => ({ top: 100 });
  p.chatLog.scrollTop = 1000;
  bar.click();
  assert.deepEqual([p.chatLog.scrollTop, p.chatStick, bubble.className], [548, false, "tchat-user is-flash"]);
  bar.click();
  assert.equal(bubble.className, "tchat-user is-flash");
  // A prompt that starts with a code fence: the fence is one line, its first line of code.
  T.termChatApply(p, { events: [{ kind: "user", text: "```sh\n\nqueue run suite --who Mars\nqueue wait 7\n```\n> then **tell** me\nand more", ts: clock - 2 }] });
  live()[0].say(false);
  assert.deepEqual(lines(), ["queue run suite --who Mars", "then tell me"]);
  assert.deepEqual(p.chatCtxText.children.map(n => n.className), ["tchat-ctx-line is-code", "tchat-ctx-line"]);
  assert.deepEqual(T.termChatCtxLines("---\n\n- [ ] a_b_c is *not* done ~~yet~~\n1. ![shot](a.png) `x*y*z`"),
                   [{ text: "a_b_c is not done yet", code: false }, { text: "1. shot x*y*z", code: false }]);
  assert.deepEqual(T.termChatCtxLines("  \n\n"), []);
  assert.equal(T.termChatCtxLines("x".repeat(900))[0].text.length, 401);
  // The terminal view, and a transcript read again without a prompt: no bar, nothing watched.
  T.termChatApply(p, { reset: true, waiting: false, events: [{ kind: "assistant", text: "Hello.", ts: clock - 1 }] });
  assert.deepEqual([bar.hidden, live().length], [true, 0]);
  // A browser without the observer: no bar (nothing says the bubble is out of view).
  IntersectionObserver = undefined;
  T.termChatApply(p, { events: [{ kind: "user", text: "Anyone?", ts: clock }] });
  assert.equal(bar.hidden, true);
  stored.clear(); sent.length = 0; viewTold.length = 0; notes.length = 0; timers.length = 0; intervals = 0;
}
const c = card("Mars");

// The header switch: hidden until the bridge offers a transcript. Its two segments are glyphs, named
// by their tooltip and accessible name.
assert.equal(c.viewSwitch.hidden, true);
assert.equal(c.viewSwitch.getAttribute("role"), "group");
assert.deepEqual(c.viewSwitch.children.map(b => [b.textContent, b.title, b.getAttribute("aria-label"), b.children.map(g => g.glyph)]),
                 [["", "Terminal", "Terminal", ["terminal"]], ["", "Chat", "Chat", ["chat"]]]);
assert.equal(c.chatPane.hidden, true);
// With no choice kept, a card whose CLI has a chat view shows it, the keys in the composer.
T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
assert.equal(c.viewSwitch.hidden, false);
assert.deepEqual([c.view, c.host.hidden, c.chatPane.hidden, c.chatInput.focused], ["chat", true, false, true]);
assert.equal(c.viewTerm.getAttribute("aria-pressed"), "false");
assert.equal(c.viewChat.getAttribute("aria-pressed"), "true");
assert.equal(stored.has("dasteam-term-view:t-Mars"), false, "the default is not a kept choice");
// The terminal, chosen on the switch, is kept and is the card's view the next time (a reload, a new link).
c.viewTerm.click();
assert.deepEqual([c.view, c.host.hidden, stored.get("dasteam-term-view:t-Mars")], ["terminal", false, "terminal"]);
T.termChatClear(c);
T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
assert.deepEqual([c.view, c.viewSwitch.hidden, c.viewTerm.getAttribute("aria-pressed")], ["terminal", false, "true"]);
// No chat view (an older bridge sends no such frame, a CLI without a transcript says so): the terminal, no switch.
{
  const plain = card("Plain");
  assert.deepEqual([plain.view, plain.viewSwitch.hidden, plain.host.hidden], ["terminal", true, false]);
  T.termChatApply(plain, { available: false });
  assert.deepEqual([plain.view, plain.viewSwitch.hidden, plain.host.hidden, plain.chatPane.hidden], ["terminal", true, false, true]);
  // A card whose terminal waits for the bridge's word shows it again with that word, either way.
  for (const [name, frame, view] of [["HeldA", { available: false }, "terminal"], ["HeldB", { available: true, cli: "claude", input: INPUT.claude }, "chat"]]) {
    const h = card(name);
    T.termHold(h, true);
    assert.equal(h.held, true);
    T.termChatApply(h, frame);
    assert.deepEqual([h.held, h.view], [false, view]);
  }
  const h = card("HeldC");
  T.termHold(h, true); T.termChatClear(h);
  assert.equal(h.held, false, "a link that closed shows the terminal");
}

// A turn: the user's bubble, the CLI's plain text, one tool call.
T.termChatApply(c, {
  reset: true,
  events: [
    { kind: "turn", state: "start", ts: clock - 42 },
    { kind: "user", text: "run ls", ts: clock - 42 },
    { kind: "assistant", text: "<script>alert(1)</script> done", ts: clock - 40 },
    { kind: "tool_call", id: "t1", name: "Bash", summary: "ls -la", input: "{\"command\":\"ls -la\"}", ts: clock - 8 },
  ],
  waiting: false,
});
c.viewChat.click();
assert.equal(c.view, "chat");
assert.equal(c.host.hidden, true);
assert.equal(c.chatPane.hidden, false);
assert.equal(c.viewChat.getAttribute("aria-pressed"), "true");
assert.equal(c.viewTerm.getAttribute("aria-pressed"), "false");
assert.equal(stored.get("dasteam-term-view:t-Mars"), "chat", "the switch's choice is kept per card");

// No "You" and no "Claude" label: the bubble and the plain text carry an accessible name instead.
const user = find(c, "tchat-user")[0];
assert.equal(user.textContent, "run ls");
assert.equal(user.getAttribute("aria-label"), "You");
assert.equal(user.children.length, 0);
const asst = find(c, "tchat-asst")[0];
assert.equal(asst.getAttribute("aria-label"), "Mars");
assert.ok(!c.chatLog.all().some(n => n.textContent === "You" || n.textContent === "Claude"), "no role labels in the transcript");
// Raw HTML stays plain text, never innerHTML.
const asstText = find(c, "tchat-text").find(n => n.textContent.includes("<script>"));
assert.ok(asstText, "assistant unsafe text must be rendered as textContent");
assert.equal(asstText.innerHTML, undefined);

// The call is one closed group; while it runs the header names it and counts.
let groups = find(c, "tchat-tools");
assert.equal(groups.length, 1);
let g = groups[0];
const head = g => g.children[0];
const rows = g => g.children[1];
assert.equal(head(g).getAttribute("aria-expanded"), "false");
assert.equal(rows(g).hidden, true);
assert.ok(g.className.includes("is-running"));
assert.equal(head(g).shownText, "Tool calls 1 Bash  ls -la running 8s");
assert.equal(head(g).children[1].iconName, "spin");
// The Working line counts from the turn's start.
assert.equal(c.chatWork.hidden, false);
assert.equal(c.chatWork.shownText, "Working · 42s");
clock += 3;
T.termChatTick(c);
assert.equal(c.chatWork.shownText, "Working · 45s");
assert.equal(head(g).shownText, "Tool calls 1 Bash  ls -la running 11s");

// Its result arrives: the group stays one node, closed, and shows names and the time taken.
T.termChatApply(c, { events: [{ kind: "tool_result", tool_use_id: "t1", content: "README.md", is_error: false, ts: clock - 0.9 }], waiting: false });
assert.equal(find(c, "tchat-tools")[0], g);
assert.ok(!g.className.includes("is-running"));
assert.equal(head(g).shownText, "Tool calls 1 Bash 10s");
assert.equal(head(g).children[1].iconName, "wrench");

// Consecutive calls join the group in place; an open group stays open. A failed call is not flagged:
// no count on the header, the same muted check on its row, its exit code as text only.
head(g).click();
assert.equal(rows(g).hidden, false);
T.termChatApply(c, {
  events: [
    { kind: "tool_call", id: "t2", name: "Read", summary: "a.py", input: "a.py", ts: clock },
    { kind: "tool_call", id: "t3", name: "Bash", summary: "make", input: "make", ts: clock },
    { kind: "tool_result", tool_use_id: "t2", content: "ok", is_error: false, ts: clock + 0.1 },
    { kind: "tool_result", tool_use_id: "t3", content: "Exit code 2\n" + Array.from({ length: 30 }, (_, i) => "line " + i).join("\n"), is_error: true, exit: 2, ts: clock + 31 },
  ],
  waiting: false,
});
groups = find(c, "tchat-tools");
assert.equal(groups.length, 1, "consecutive tool calls must share one group");
assert.equal(groups[0], g, "the group is appended in place, not rebuilt");
assert.equal(rows(g).hidden, false, "an open group stays open when calls append");
assert.equal(g.className, "tchat-tools is-open");
assert.equal(head(g).shownText, "Tool calls 3 42s");
assert.ok(!g.all().some(n => /failed/.test(n.textContent) || /err/.test(n.className)), "a failure is not flagged");
const callRows = find(c, "tchat-call");
assert.deepEqual(callRows.map(r => r.shownText), ["Bash ls -la 10s", "Read a.py 0.1s", "Bash make exit 2 · 31s"]);
assert.deepEqual(callRows.map(r => r.children[1].iconName), ["ok", "ok", "ok"]);
assert.deepEqual(callRows.map(r => r.children[1].className), ["tchat-ico", "tchat-ico", "tchat-ico"], "one muted mark, whatever the exit");
// A row opens to Input, Result (first lines, then all) and Copy.
const detail = () => rows(g).children[5];
assert.equal(detail().hidden, true);
callRows[2].click();
assert.equal(detail().hidden, false);
assert.equal(callRows[2].getAttribute("aria-expanded"), "true");
let pres = detail().all().filter(n => n.tag === "pre");
assert.equal(pres[0].textContent, "make");
assert.equal(pres[1].textContent.split("\n").length, 12);
assert.ok(detail().all().some(n => n.textContent === "Result · exit 2" && n.className === "tchat-cap"));
assert.ok(detail().all().some(n => n.tag === "button" && n.textContent === "Copy"));
const more = detail().all().find(n => n.tag === "button" && n.textContent === "Show all 31 lines");
assert.ok(more);
more.click();
pres = detail().all().filter(n => n.tag === "pre");
assert.equal(pres[1].textContent.split("\n").length, 31);
assert.ok(!detail().all().some(n => n.textContent.startsWith("Show all")));
for (const n of detail().all()) assert.equal(n.innerHTML, undefined);

// Notices: one line each with label, one line of detail and the time; a command's output folds into
// the command; a notice ends the tool group; the turn's end ends Working.
T.termChatApply(c, {
  events: [
    { kind: "notice", notice_kind: "task_notification", label: "Background task finished", summary: "Re-arm the listener", detail: "Task ID: t99\n<b>raw</b>", ts: 1798263060 },
    { kind: "notice", notice_kind: "command", label: "/login", summary: "", detail: "" },
    { kind: "notice", notice_kind: "command_output", label: "Command output", summary: "Login successful", detail: "Login successful" },
    { kind: "notice", notice_kind: "system_reminder", label: "System reminder", summary: "note", detail: "full reminder" },
    { kind: "notice", text: "record too large, skipped" },
    { kind: "tool_call", id: "t4", name: "Bash", summary: "echo ok", input: "{}", ts: clock },
    { kind: "turn", state: "end", ts: clock + 1 },
  ],
  waiting: false,
});
const noticeEls = find(c, "tchat-notice");
assert.equal(noticeEls.length, 4, "command output must fold into the command's notice");
assert.deepEqual(noticeEls.map(n => n.children[0].children.slice(1, 3).map(x => x.textContent)),
  [["Background task finished", "Re-arm the listener"], ["/login", "Login successful"], ["System reminder", "note"], ["record too large, skipped", ""]]);
assert.match(noticeEls[0].children[0].children[4].textContent, /^\d\d:\d\d$/);
assert.equal(noticeEls[0].getAttribute("data-notice-kind"), "task_notification");
assert.equal(noticeEls[0].children[1].hidden, true);
noticeEls[0].children[0].click();
assert.equal(noticeEls[0].children[1].hidden, false);
assert.equal(noticeEls[0].children[1].textContent, "Task ID: t99\n<b>raw</b>");
assert.equal(noticeEls[0].children[1].innerHTML, undefined);
assert.equal(noticeEls[1].children[1].textContent, "Output:\nLogin successful");
assert.equal(noticeEls[3].children[0].disabled, true, "a notice without detail does not open");
assert.equal(find(c, "tchat-tools").length, 2, "a notice between tool calls starts a new group");
assert.equal(c.chatWork.hidden, true, "the turn ended");
// A call the ended turn left without a result does not spin for ever.
const orphan = find(c, "tchat-tools")[1];
assert.ok(!orphan.className.includes("is-running"));
assert.equal(orphan.all().find(n => n.className.includes("tchat-call")).children[1].iconName, "none");
// Opened rows, groups and notices survive a redraw of the transcript.
T.termSetView(c, "terminal");
T.termSetView(c, "chat");
g = find(c, "tchat-tools")[0];
assert.equal(rows(g).hidden, false);
assert.equal(rows(g).children[5].hidden, false);
assert.equal(find(c, "tchat-notice")[0].children[1].hidden, false);
assert.equal(stored.get("dasteam-term-view:t-Mars"), "chat", "only the switch changes the kept choice");

// Scrolled up: new items count on the pill; the pill jumps down.
assert.equal(c.chatPill.hidden, true);
c.chatLog.scrollHeight = 1000; c.chatLog.clientHeight = 300; c.chatLog.scrollTop = 100;
c.chatLog.on.scroll();
assert.equal(c.chatStick, false);
T.termChatApply(c, { events: [{ kind: "user", text: "one" }, { kind: "assistant", text: "two" }, { kind: "turn", state: "end" }], waiting: false });
assert.equal(c.chatLog.scrollTop, 100, "a reader scrolled up is not moved");
assert.equal(c.chatPill.hidden, false);
assert.equal(c.chatPill.shownText, "2 new below");
T.termChatApply(c, { events: [{ kind: "assistant", text: "three" }, { kind: "turn", state: "end" }], waiting: false });
assert.equal(c.chatPill.shownText, "3 new below");
c.chatPill.click();
assert.equal(c.chatLog.scrollTop, 1000);
assert.equal(c.chatPill.hidden, true);
assert.equal(c.chatStick, true);

// Sending while the CLI is idle: the message shows at once, pending, and becomes a bubble of the
// transcript when the transcript shows it. It is never offered Send now.
const queued = () => find(c, "tchat-queued");
c.chatInput.value = "hello claude";
T.termChatSend(c);
assert.deepEqual(sent, ["\x1b[200~hello claude\x1b[201~", "\r"]);
assert.equal(c.chatInput.value, "");
assert.equal(queued().length, 1);
assert.equal(queued()[0].shownText, "hello claude Sending…");
assert.equal(queued()[0].getAttribute("data-state"), "sending");
assert.equal(JSON.parse(stored.get("dasteam-chat-queued:t-Mars"))[0].text, "hello claude");
T.termChatApply(c, { events: [{ kind: "turn", state: "start", ts: clock }, { kind: "user", text: "hello claude", ts: clock }], waiting: false });
assert.equal(queued().length, 0, "the transcript's record replaces the pending bubble");
assert.equal(find(c, "tchat-user").at(-1).textContent, "hello claude");
assert.equal(stored.has("dasteam-chat-queued:t-Mars"), false);

// Sending while a turn runs: a queued bubble with its line and both actions, at once.
sent.length = 0;
c.chatInput.value = "line one\nline two";
T.termChatSend(c);
assert.deepEqual(sent, ["\x1b[200~line one\nline two\x1b[201~", "\r"]);
assert.equal(queued()[0].getAttribute("data-state"), "queued");
assert.equal(queued()[0].shownText, "line one\nline two Queued · delivered at Mars's next step Send now Edit");
// The CLI's own queue record confirms it; a second message queues behind it.
T.termChatApply(c, { events: [{ kind: "queue", op: "enqueue", text: "line one\nline two", ts: clock }], waiting: false });
assert.equal(queued().length, 1, "the CLI's queue record is the same message, not a second one");
c.chatInput.value = "second";
T.termChatSend(c);
T.termChatApply(c, { events: [{ kind: "queue", op: "enqueue", text: "second", ts: clock }], waiting: false });
assert.equal(queued().length, 2);
// A message queued in the terminal shows the same way, though this page did not send it.
T.termChatApply(c, { events: [{ kind: "queue", op: "enqueue", text: "typed in the terminal", ts: clock }], waiting: false });
assert.deepEqual(queued().map(q => q.children[0].textContent), ["line one\nline two", "second", "typed in the terminal"]);
assert.equal(JSON.parse(stored.get("dasteam-chat-queued:t-Mars")).length, 2, "only this page's own messages are kept for a reload");

// Edit takes the message back into the box: Up gives the CLI's queue back to its input box, the
// box is cleared line by line, and the other queued messages are sent again.
sent.length = 0;
const button = (q, text) => q.all().find(n => n.tag === "button" && n.textContent === text);
button(queued()[1], "Edit").click();
assert.deepEqual(sent, ["\x1b[A" + "\x15\x7f".repeat(4 + 2)]);
assert.equal(c.chatInput.value, "second");
assert.equal(c.chatInput.focused, true);
assert.deepEqual(queued().map(q => q.children[0].textContent), ["line one\nline two", "typed in the terminal"]);
sent.length = 0;
for (const f of timers.splice(0)) f();
assert.deepEqual(sent, ["\x1b[200~line one\nline two\x1b[201~", "\r", "\x1b[200~typed in the terminal\x1b[201~", "\r"]);
// The CLI reports its queue given back, then the two taken in again: they stay, the edited one is gone.
T.termChatApply(c, { events: [
  { kind: "queue", op: "popAll", text: "line one\nline two" }, { kind: "queue", op: "popAll", text: "second" },
  { kind: "queue", op: "popAll", text: "typed in the terminal" },
  { kind: "queue", op: "enqueue", text: "line one\nline two" }, { kind: "queue", op: "enqueue", text: "typed in the terminal" },
], waiting: false });
assert.deepEqual(queued().map(q => [q.children[0].textContent, q.getAttribute("data-state")]),
  [["line one\nline two", "queued"], ["typed in the terminal", "queued"]]);
c.chatInput.value = "";

// Send now: Esc to the pane, nothing typed again; the bubbles wait for the transcript.
sent.length = 0;
button(queued()[0], "Send now").click();
assert.deepEqual(sent, ["\x1b"]);
assert.deepEqual(queued().map(q => q.shownText), ["line one\nline two Sending now…", "typed in the terminal Sending now…"]);
T.termChatApply(c, { events: [
  { kind: "notice", notice_kind: "interrupted", label: "Interrupted", summary: "", detail: "", ts: clock },
  { kind: "turn", state: "start", ts: clock }, { kind: "user", text: "line one\nline two", ts: clock },
  { kind: "user", text: "typed in the terminal", ts: clock },
], waiting: false });
assert.equal(queued().length, 0);
assert.deepEqual(find(c, "tchat-user").slice(-2).map(n => n.textContent), ["line one\nline two", "typed in the terminal"]);
assert.equal(stored.has("dasteam-chat-queued:t-Mars"), false);

// A queued message taken back in the terminal (the CLI's popAll) is no longer shown as queued.
T.termChatApply(c, { events: [{ kind: "queue", op: "enqueue", text: "never mind" }, { kind: "queue", op: "popAll", text: "never mind" }], waiting: false });
assert.equal(queued().length, 0);
// A queued slash command is delivered as a command notice.
T.termChatApply(c, { events: [{ kind: "queue", op: "enqueue", text: "/model sonnet" },
  { kind: "notice", notice_kind: "command", label: "/model", summary: "sonnet", detail: "" }], waiting: false });
assert.equal(queued().length, 0);
// A Claude Code scheduled task firing clears its queue entry and shows as a notice (both replay and live streaming).
const schedEvents = [
  { kind: "queue", op: "enqueue", text: "Scheduled reminder: check PR #10785", ts: clock },
  { kind: "notice", notice_kind: "scheduled_task", label: "Scheduled task", summary: "Scheduled reminder: check PR #10785", detail: "Task ID: 26c7a8c3\nCron: 58 14 29 12 *", ts: clock },
  { kind: "turn", state: "start", ts: clock },
  { kind: "queue", op: "remove", text: "Scheduled reminder: check PR #10785", ts: clock },
];
const usersBeforeSched = find(c, "tchat-user").length;
T.termChatApply(c, { events: schedEvents, waiting: false });
assert.equal(queued().length, 0);
assert.equal(find(c, "tchat-user").length, usersBeforeSched);
assert.equal(find(c, "tchat-notice").filter(n => n.getAttribute("data-notice-kind") === "scheduled_task").length, 1);
for (const ev of schedEvents) T.termChatApply(c, { events: [ev], waiting: false });
assert.equal(queued().length, 0);
assert.equal(find(c, "tchat-user").length, usersBeforeSched);
assert.equal(find(c, "tchat-notice").filter(n => n.getAttribute("data-notice-kind") === "scheduled_task").length, 2);

// A sent message the transcript never shows says so after a while, with Edit and Dismiss.
T.termChatApply(c, { events: [{ kind: "turn", state: "end", ts: clock }], waiting: false });
c.chatInput.value = "lost?";
T.termChatSend(c);
assert.equal(queued()[0].shownText, "lost? Sending…");
// An older record with the same text is not this message.
T.termChatApply(c, { events: [{ kind: "user", text: "lost?", ts: clock - 3600 }], waiting: false });
assert.equal(queued().length, 1);
clock += 9;
T.termChatTick(c);
assert.equal(queued()[0].shownText, "lost? Sent to the terminal; not confirmed in the session log Edit Dismiss");
sent.length = 0;
button(queued()[0], "Edit").click();
assert.deepEqual(sent, [], "a message the CLI does not hold is taken back without keys");
assert.equal(c.chatInput.value, "lost?");
assert.equal(queued().length, 0);

// A reload: this page's pending messages come back and wait to be seen in the transcript again.
stored.set("dasteam-chat-queued:t-Venus", JSON.stringify([{ text: "still pending", at: clock * 1000 }, { text: "delivered meanwhile", at: clock * 1000 }]));
stored.set("dasteam-term-view:t-Venus", "chat");
const v = card("Venus");
T.termChatApply(v, { available: true, cli: "claude", input: INPUT.claude });
assert.equal(v.view, "chat", "the kept choice is applied when the chat view becomes available");
T.termChatApply(v, { reset: true, events: [
  { kind: "turn", state: "start", ts: clock - 5 }, { kind: "user", text: "earlier", ts: clock - 5 },
  { kind: "queue", op: "enqueue", text: "still pending", ts: clock }, { kind: "queue", op: "enqueue", text: "delivered meanwhile", ts: clock },
  { kind: "queue", op: "remove", text: "delivered meanwhile", ts: clock + 1 }, { kind: "user", text: "delivered meanwhile", ts: clock },
], waiting: false });
assert.deepEqual(find(v, "tchat-queued").map(q => [q.children[0].textContent, q.getAttribute("data-state")]), [["still pending", "queued"]]);
assert.deepEqual(JSON.parse(stored.get("dasteam-chat-queued:t-Venus")).map(q => q.text), ["still pending"]);

// The CLI waits for the user: the chat view stays, with the notice; it does not jump to the terminal.
T.termChatApply(c, { waiting: true, wait_reason: "permission" });
assert.equal(c.view, "chat");
assert.equal(c.note.textContent, "waiting for you in the terminal");
// The bar above the composer names the member and opens the terminal; the kept choice stays.
assert.deepEqual([c.chatWait.hidden, c.chatWait.shownText], [false, "Mars is waiting for you in the terminal Open terminal"]);
assert.equal(c.chatPane.children.indexOf(c.chatWait), c.chatPane.children.length - 2, "the bar is the line above the composer");
{
  const kept = stored.get("dasteam-term-view:t-Mars");
  c.chatWaitOpen.click();
  assert.deepEqual([c.view, c.host.hidden, stored.get("dasteam-term-view:t-Mars")], ["terminal", false, kept]);
  c.viewChat.click();
}
T.termChatApply(c, { waiting: false, wait_reason: null });
assert.equal(c.note.textContent, "");
assert.deepEqual([c.chatWait.hidden, c.chatWaitText.textContent], [true, ""]);
// The switch goes back; a detached card shows the terminal and hides the switch, the choice kept.
c.viewTerm.click();
assert.equal(c.view, "terminal");
assert.equal(c.host.hidden, false);
assert.equal(stored.get("dasteam-term-view:t-Mars"), "terminal");
c.viewChat.click();
T.termChatClear(c);
assert.equal(c.viewSwitch.hidden, true);
assert.equal(c.view, "terminal");
assert.equal(stored.get("dasteam-term-view:t-Mars"), "chat");
T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
assert.equal(c.view, "chat");

// Codex, by its declared capabilities: a message sent while a turn runs is held without a record of
// it. It stays "Queued" with Send now and without Edit, however long, and Send now sends Esc alone.
sent.length = 0;
const x = card("Codex", "codex");
T.termChatApply(x, { available: true, cli: "codex", input: INPUT.codex });
x.viewChat.click();
T.termChatApply(x, { reset: true, events: [{ kind: "turn", state: "start", ts: clock }, { kind: "tool_call", id: "call_1", name: "exec", summary: "sleep 60", input: "sleep 60", ts: clock }], waiting: false });
x.chatInput.value = "and the logs";
T.termChatSend(x);
const xq = () => find(x, "tchat-queued");
assert.equal(xq()[0].shownText, "and the logs Queued · delivered at Codex's next step Send now");
clock += 60;
T.termChatTick(x);
assert.equal(xq()[0].getAttribute("data-state"), "queued", "a held message is not reported missing while its turn runs");
// A reload within the turn: the message is still held.
T.termChatApply(x, { reset: true, events: [{ kind: "turn", state: "start", ts: clock - 60 }], waiting: false });
T.termChatTick(x);
assert.equal(xq()[0].shownText, "and the logs Queued · delivered at Codex's next step Send now");
sent.length = 0;
button(xq()[0], "Send now").click();
assert.deepEqual(sent, ["\x1b"], "Esc alone: the text is never sent again");
T.termChatApply(x, { events: [{ kind: "notice", notice_kind: "interrupted", label: "Interrupted", summary: "", detail: "", ts: clock },
  { kind: "turn", state: "end", ts: clock }, { kind: "turn", state: "start", ts: clock }, { kind: "user", text: "and the logs", ts: clock }], waiting: false });
assert.equal(xq().length, 0);
// Once the turn has ended, a message the transcript does not show is reported as for every CLI.
T.termChatApply(x, { events: [{ kind: "turn", state: "end", ts: clock }], waiting: false });
x.chatInput.value = "idle one";
T.termChatSend(x);
assert.equal(xq()[0].shownText, "idle one Sending…");
clock += 9;
T.termChatTick(x);
// Codex declares no way to take a message back: no Edit.
assert.equal(xq()[0].shownText, "idle one Sent to the terminal; not confirmed in the session log Dismiss");

// agy, by its declared capabilities: a message sent while a turn runs is held until the turn ends.
// Send now is Alt-M, which leaves the turn running; there is no Edit.
sent.length = 0;
const y = card("Saturn", "agy");
T.termChatApply(y, { available: true, cli: "agy", input: INPUT.agy });
y.viewChat.click();
T.termChatApply(y, { reset: true, events: [{ kind: "turn", state: "start", ts: clock }, { kind: "tool_call", id: "agy-1-0", name: "run_command", summary: "sleep 60", input: "sleep 60", ts: clock }], waiting: false });
const yq = () => find(y, "tchat-queued");
const send = text => { y.chatInput.value = text; T.termChatSend(y); };
send("status?");
send("and the\nlogs");
assert.equal(yq()[0].shownText, "status? Queued · delivered when Saturn's turn ends Send now");
// At a question Alt-M does nothing, so nothing is sent and the messages stay queued.
sent.length = 0;
T.termChatApply(y, { waiting: true, wait_reason: "question" });
button(yq()[0], "Send now").click();
assert.deepEqual(sent, []);
assert.equal(yq()[0].getAttribute("data-state"), "queued");
T.termChatApply(y, { waiting: false, wait_reason: null });
button(yq()[0], "Send now").click();
assert.deepEqual(sent, ["\x1bm"], "Alt-M alone: the text is never sent again");
assert.deepEqual(yq().map(q => q.getAttribute("data-state")), ["sending", "sending"]);
// The current step may take long: not reported missing while the turn runs.
clock += 60;
T.termChatTick(y);
assert.equal(yq()[0].shownText, "status? Sending now…");
// agy records all it held as one message, with what was typed in its terminal.
T.termChatApply(y, { events: [{ kind: "turn", state: "start", ts: clock }, { kind: "user", text: "status?\ntyped there\nand the\nlogs", ts: clock }], waiting: false });
assert.equal(yq().length, 0);
// Held to the turn's end without Send now: the one record delivers both; a part of a line is no match.
send("one");
send("two");
send("log");
T.termChatApply(y, { events: [{ kind: "turn", state: "end", ts: clock }, { kind: "turn", state: "start", ts: clock }, { kind: "user", text: "one\ntwo\ncatalog", ts: clock }], waiting: false });
assert.deepEqual(yq().map(q => q.children[0].textContent), ["log"]);
// An older record is not this message.
T.termChatApply(y, { events: [{ kind: "user", text: "x\nlog", ts: clock - 3600 }], waiting: false });
assert.equal(yq().length, 1);
T.termChatApply(y, { events: [{ kind: "user", text: "log", ts: clock }, { kind: "turn", state: "end", ts: clock }], waiting: false });
assert.equal(yq().length, 0);
// Idle: sent at once, and reported when the session log never shows it.
send("idle one");
assert.equal(yq()[0].shownText, "idle one Sending…");
clock += 9;
T.termChatTick(y);
assert.equal(yq()[0].shownText, "idle one Sent to the terminal; not confirmed in the session log Dismiss");
find(y, "tchat-qact")[0].click();
assert.equal(yq().length, 0);
// A card whose bridge sends no capabilities offers nothing either.
const z = card("Old");
T.termChatApply(z, { available: true, cli: "claude" });
z.viewChat.click();
T.termChatApply(z, { reset: true, events: [{ kind: "turn", state: "start", ts: clock }], waiting: false });
z.chatInput.value = "hm";
T.termChatSend(z);
assert.equal(find(z, "tchat-queued")[0].shownText, "hm Sending…");

// Team mail. The card tells the bridge when its chat view opens and closes; nothing before a chat view exists.
{
  viewTold.length = 0;
  const m = card("Pluto");
  T.termSetView(m, "chat");
  assert.deepEqual(viewTold, []);
  T.termChatApply(m, { available: true, cli: "claude", input: INPUT.claude });
  assert.deepEqual(viewTold, [["Pluto", true]], "the card opens in its chat view and says so");
  T.termSetView(m, "chat", true);
  T.termSetView(m, "chat", true);
  T.termSetView(m, "terminal", true);
  T.termSetView(m, "chat", true);
  assert.deepEqual(viewTold, [["Pluto", true], ["Pluto", false], ["Pluto", true]]);
  // A card whose kept choice is the terminal tells the bridge that its chat view is closed.
  stored.set("dasteam-term-view:t-Charon", "terminal");
  const n = card("Charon");
  T.termChatApply(n, { available: true, cli: "claude", input: INPUT.claude });
  assert.deepEqual(viewTold.filter(v => v[0] === "Charon"), [["Charon", false]]);
  const ev = (kind, ts, more) => Object.assign({ kind, ts }, more);
  T.termChatApply(m, { reset: true, events: [
    ev("assistant", 100, { text: "first" }),
    ev("tool_call", 110, { id: "a", name: "Bash", summary: "ls", input: "ls" }),
    ev("tool_result", 111, { tool_use_id: "a", content: "x" }),
    ev("tool_call", 112, { id: "b", name: "Bash", summary: "msg send", input: "msg send --to Venus --kind result -" }),
    ev("tool_result", 113, { tool_use_id: "b", content: "sent #52 [team:9]" }),
    ev("tool_call", 114, { id: "c", name: "Bash", summary: "msg read 7", input: "msg read 7" }),
    ev("tool_result", 115, { tool_use_id: "c", content: "#7 Venus: another mail" }),
    ev("tool_call", 116, { id: "d", name: "Bash", summary: "echo", input: "echo '#52'" }),
    ev("tool_result", 117, { tool_use_id: "d", content: "#52" }),
    ev("assistant", 130, { text: "last" }),
  ] });
  const rows = () => m.chatFlow.children.map(n => n.className.split(" ")[0] + (n.attrs["data-mail-id"] ? "#" + n.attrs["data-mail-id"] : ""));
  const groupN = () => find(m, "tchat-tools-n").map(n => n.textContent);
  assert.deepEqual(rows(), ["tchat-asst", "tchat-tools", "tchat-asst"]);
  assert.deepEqual(groupN(), ["4"]);
  const mail = [
    { id: 40, dir: "in", who: ["Venus"], kind: "note", subject: "too old", body: "", ts: 50, state: "acked", ref: null, by: [] },
    { id: 51, dir: "in", who: ["Venus"], kind: "request", subject: "Second test <b>message</b>", body: "Body <img src=x onerror=1>", body_cut: true,
      ts: 105, task: 8491, thread: 44, state: "answered", ref: 52, by: [] },
    { id: 52, dir: "out", who: ["Venus", "Neptune"], kind: "result", subject: "Got it", body: "ok", ts: 113, thread: 44, state: "acked", ref: null, by: ["Venus"] },
    { id: 53, dir: "in", who: ["Saturn"], kind: "review", subject: "PR 474", body: "b", ts: 140, state: "waiting", ref: null, by: [] },
    { id: 54, dir: "out", who: ["Saturn"], kind: "note", subject: "plain", body: "b", ts: 141, state: "", ref: null, by: [] },
    // As the bridge gives them now: both ends, whatever the direction, and the sender's team when it is another.
    { id: 55, dir: "in", who: ["Nestor"], from: "Nestor", from_team: "perf", to: ["Pluto", "Venus"], kind: "decision", subject: "ruled", body: "b", ts: 142, state: "", ref: null, by: [] },
    { id: 56, dir: "out", who: ["Venus", "Mars", "Saturn", "Neptune", "*"], from: "Pluto", from_team: null, to: ["Venus", "Mars", "Saturn", "Neptune", "*"], kind: "note",
      subject: "to many", body: "b", ts: 143, state: "", ref: null, by: [] },
  ];
  T.termChatApply(m, { mail });
  // By time: #51 before the tools; the `msg send` call whose result names #52 has left the group, and #52
  // stands in its place, splitting the group; a `msg` call for a mail that is no row and a call that only
  // prints the number stay. Mail older than the history is left out.
  assert.deepEqual(rows(), ["tchat-asst", "tchat-mail#51", "tchat-tools", "tchat-mail#52", "tchat-tools", "tchat-asst", "tchat-mail#53", "tchat-mail#54", "tchat-mail#55", "tchat-mail#56"]);
  assert.deepEqual(groupN(), ["1", "2"]);
  const mails = find(m, "tchat-mail");
  const meta = n => n.children[0].children[1].children[0].children.map(x => x.textContent || x.children.map(y => y.textContent).join(""));
  // Both ends are always named, the sender first: a mail that came in names the member as its recipient,
  // one that went out as its sender (a row of a bridge that gives only the other end, `who`, too).
  assert.deepEqual(meta(mails[0]).slice(0, 3), ["Venus → Pluto", "request", "#51"]);
  assert.deepEqual(meta(mails[1]).slice(0, 3), ["Pluto → Venus, Neptune", "result", "#52"]);
  assert.equal(mails[0].attrs["aria-label"], "Team mail Venus → Pluto");
  // The member's own name is muted and the other party is marked; a sender of another team has its team.
  const ends = n => n.children[0].children[1].children[0].children[0].children.filter(x => x.className).map(x => [x.className.replace("tchat-mail-", ""), x.textContent]);
  assert.deepEqual(ends(mails[0]), [["end", "Venus"], ["arrow", " → "], ["end is-me", "Pluto"]]);
  assert.deepEqual(ends(mails[4]), [["end", "Nestor"], ["team", " · perf"], ["arrow", " → "], ["end is-me", "Pluto"], ["end", "Venus"]]);
  assert.equal(meta(mails[4])[0], "Nestor · perf → Pluto, Venus");
  // More than three recipients: the first two and how many more; the tooltip and the label name them all.
  assert.equal(meta(mails[5])[0], "Pluto → Venus, Mars +3");
  assert.equal(mails[5].children[0].children[1].children[0].children[0].title, "Pluto → Venus, Mars, Saturn, Neptune, everyone");
  assert.equal(mails[5].attrs["aria-label"], "Team mail Pluto → Venus, Mars, Saturn, Neptune, everyone");
  assert.deepEqual(find(m, "tchat-mail-chip").map(n => [n.textContent, n.className.includes("is-answered")]),
    [["answered #52", true], ["acked by Venus", false], ["waiting", false]]);
  // Subject and body are text, never markup; the body opens on a click and stays open over a new frame.
  assert.equal(find(m, "tchat-mail-subject")[0].textContent, "Second test <b>message</b>");
  let body = find(m, "tchat-mail-body")[0];
  assert.equal(body.hidden, true);
  assert.equal(body.textContent, "Body <img src=x onerror=1> …");
  assert.equal(body.children[0].textContent, "Task 8491 · thread #44");
  mails[0].children[0].click();
  assert.equal(body.hidden, false);
  assert.equal(mails[0].children[0].attrs["aria-expanded"], "true");
  T.termChatApply(m, { mail: mail.map(x => (x.id === 53 ? Object.assign({}, x, { state: "acked" }) : x)) });
  assert.equal(find(m, "tchat-mail-body")[0].hidden, false);
  assert.deepEqual(find(m, "tchat-mail-chip").map(n => n.textContent), ["answered #52", "acked by Venus", "acked"]);
  // A call whose result arrives later and names a mail row leaves its group then.
  T.termChatApply(m, { events: [ev("tool_call", 150, { id: "e", name: "Bash", summary: "msg ack 53", input: "msg ack 53 plan" })] });
  assert.deepEqual(groupN(), ["1", "2", "1"]);
  T.termChatApply(m, { events: [ev("tool_result", 151, { tool_use_id: "e", content: "acked #53" })] });
  assert.deepEqual(groupN(), ["1", "2"]);
  // In the terminal view a mail frame draws nothing, and the rows are there when the chat view opens.
  T.termSetView(m, "terminal", true);
  T.termChatApply(m, { mail: mail.slice(0, 2) });
  T.termSetView(m, "chat", true);
  assert.deepEqual(find(m, "tchat-mail").map(n => n.attrs["data-mail-id"]), ["51"]);
}

// The composer. Its round button is Send, off while the box is empty; while a turn runs and the box is
// empty it is Stop, which sends the adapter's interrupt keys and nothing else.
const k = card("Kepler");
const primary = () => [k.chatSendBtn.getAttribute("aria-label"), k.chatSendBtn.disabled];
assert.equal(k.chatInput.getAttribute("placeholder"), "Message Kepler");
assert.deepEqual(primary(), ["Send", true]);
T.termChatApply(k, { available: true, cli: "claude", input: INPUT.claude });
assert.equal(k.mic.hidden, true, "the Mic leaves the header on a card with a chat view");
k.viewChat.click();
T.termChatApply(k, { reset: true, events: [{ kind: "user", text: "hi", ts: clock - 9 }, { kind: "turn", state: "end", ts: clock - 8 }], waiting: false });
assert.deepEqual(primary(), ["Send", true], "idle and empty: nothing to send, nothing to stop");
k.chatInput.value = "go on";
k.chatInput.on.input();
assert.deepEqual(primary(), ["Send", false]);
assert.equal(k.chatSendBtn.title, "Send · Enter sends · Shift+Enter new line");
k.chatInput.value = "";
k.chatInput.on.input();
T.termChatApply(k, { events: [{ kind: "turn", state: "start", ts: clock }], waiting: false });
assert.deepEqual(primary(), ["Stop", false]);
assert.equal(k.chatSendBtn.className, "tchat-send is-stop");
k.chatInput.value = "and then";
k.chatInput.on.input();
assert.deepEqual(primary(), ["Send", false], "with text in the box it sends (and the CLI queues)");
sent.length = 0;
k.chatSendBtn.click();
assert.deepEqual(sent, ["\x1b[200~and then\x1b[201~", "\r"]);
assert.equal(k.chatInput.value, "");
assert.deepEqual(primary(), ["Stop", false]);
assert.equal(find(k, "tchat-queued")[0].getAttribute("data-state"), "queued");
// Enter in the empty box while a turn runs does not stop it: Stop is a click.
sent.length = 0;
k.chatInput.on.keydown({ key: "Enter", preventDefault() {} });
assert.deepEqual(sent, []);
k.chatSendBtn.click();
assert.deepEqual(sent, ["\x1b"], "Stop sends the interrupt keys alone");
assert.equal(find(k, "tchat-queued")[0].shownText, "and then Sending now…", "the same keys deliver what the CLI holds");
// While the CLI asks for something, Stop would decline it: it is off, and says why.
T.termChatApply(k, { waiting: true, wait_reason: "permission" });
T.termChatTick(k);
assert.deepEqual(primary(), ["Stop", true]);
assert.match(k.chatSendBtn.title, /answer it in the terminal/);
sent.length = 0;
k.chatSendBtn.click();
assert.deepEqual(sent, []);
T.termChatApply(k, { waiting: false, wait_reason: null });
T.termChatTick(k);
assert.deepEqual(primary(), ["Stop", false]);
T.termChatApply(k, { events: [{ kind: "turn", state: "end", ts: clock + 1 }], waiting: false });
assert.deepEqual(primary(), ["Send", true], "the turn ended: Send again");
// A CLI whose adapter declares no stop keys has no Stop.
T.termChatApply(y, { events: [{ kind: "turn", state: "start", ts: clock + 2 }], waiting: false });
assert.equal(y.chatSendBtn.getAttribute("aria-label"), "Send");
assert.equal(y.chatSendBtn.disabled, true);

// The composer's Mic: dictation goes into the box at the cursor and stays there; nothing is sent.
sent.length = 0;
k.chatInput.value = "Check the logs";
k.chatInput.selectionStart = k.chatInput.selectionEnd = 5;
assert.equal(k.chatMicInfo.hidden, true);
k.chatMic.click();
assert.equal(k.chatMic.className, "tchat-ib listening");
assert.equal(k.chatMic.getAttribute("aria-pressed"), "true");
assert.equal(k.chatMicInfo.hidden, false, "the level meter and the timer show while listening");
assert.equal(k.chatMicTime.textContent, "0:00");
const rec = recs[recs.length - 1];
const said = (text, final) => rec.onresult({ results: [Object.assign([{ transcript: text }], { isFinal: final })] });
said("all of", false);
assert.equal(k.chatInput.value, "Check all of the logs", "the words show in the box as they are heard");
said("all of yesterday's", true);
assert.equal(k.chatInput.value, "Check all of yesterday's the logs");
k.chatMic.click();
assert.equal(k.chatMic.className, "tchat-ib");
assert.equal(k.chatMicInfo.hidden, true);
assert.equal(k.chatInput.value, "Check all of yesterday's the logs", "the text stays, to be edited");
assert.deepEqual(sent, [], "dictation sends nothing and pastes nothing into the terminal");
assert.equal(k.speech, null);
assert.deepEqual(primary(), ["Send", false]);
// The card loses its chat view: the Mic is back in the header.
T.termChatClear(k);
assert.equal(k.mic.hidden, false);

// Durations as the design writes them.
assert.deepEqual([0.1, 2.1, 9.96, 14, 59.6, 62, 3725].map(T.termChatDur), ["0.1s", "2.1s", "10s", "14s", "1m 00s", "1m 02s", "62m 05s"]);
assert.deepEqual([0, 8.9, 62].map(T.termChatElapsed), ["0s", "8s", "1m 02s"]);

// The composer's prompt.md button: the member's draft file in a card over the chat view; closing the
// card puts its text into the composer and empties the file.
// File paths in the transcript's text are links that open the member's file card, as in the terminal.
{
  const p = card("Paths");
  T.termChatApply(p, { available: true, cli: "claude", input: INPUT.claude });
  const links = n => n.all().filter(x => x.className === "tchat-path");
  const shape = n => links(n).map(a => [a.textContent, a.getAttribute("data-path"), a.getAttribute("data-at"), a.title]);
  const spec = "/home/wrw/work/state/verex-main/examples/slab/upstream/src/lib.spec.lean";
  const proof = "/home/wrw/work/state/verex-main/examples/slab/upstream/src/lib.proof.lean";
  const owner = "Links like this are not clickable in chat view.\n- Local copy: " + spec + "\n- Proofs: lib.proof.lean, in the same folder.";
  T.termChatApply(p, { reset: true, waiting: false, events: [
    { kind: "user", text: owner, ts: clock - 9 }, { kind: "assistant", text: owner, ts: clock - 8 },
    { kind: "user", text: "no link here: version 1.2.3, e.g. this", ts: clock - 7 }] });
  // The owner's two lines, in his message and in the member's: both are links, and the bare name is
  // the file beside the path before it. The title says what a click opens; the text is unchanged.
  for (const box of [find(p, "tchat-user")[0], find(p, "tchat-text")[0]]) {
    assert.deepEqual(shape(box), [[spec, spec, "", spec], ["lib.proof.lean", proof, "", proof]]);
    assert.equal(box.children.map(k => k.textContent).join(""), owner, "the message's text is what it was");
    assert.deepEqual(links(box).map(a => [a.tag, a.getAttribute("role"), a.getAttribute("tabindex")]), [["a", "link", "0"], ["a", "link", "0"]]);
  }
  // A text without a path is the element it was: its text, no children.
  const plain = find(p, "tchat-user")[1];
  assert.deepEqual([plain.textContent, plain.children.length], ["no link here: version 1.2.3, e.g. this", 0]);

  // What is a path is the terminal's rule: a line and column, the trailing full stop left out.
  const parts = (text, ctx = { dir: null }) => (T.termChatPathParts(text, ctx) || []).filter(x => typeof x !== "string").map(x => [x.text, x.path, x.at]);
  assert.deepEqual(parts("error in src/dasteam/cli.py:12:3: bad"), [["src/dasteam/cli.py:12:3", "src/dasteam/cli.py", 12]]);
  assert.deepEqual(parts("see ~/notes/plan.md."), [["~/notes/plan.md", "~/notes/plan.md", null]]);
  assert.equal(T.termChatPathParts("version 1.2.3, e.g. nothing, i.e. none", { dir: null }), null);
  // A path inside a URL is not one.
  assert.deepEqual(parts("at https://example.com/notes/guide.html and notes/guide.md"), [["notes/guide.md", "notes/guide.md", null]]);
  // A bare name with no path before it is left to the member's working directory.
  assert.deepEqual(parts("open README.md"), [["README.md", "README.md", null]]);
  // The nearest earlier path with a directory part gives the folder; a path followed by `/` is the folder.
  assert.deepEqual(parts("/a/x.rs then b/y.rs then zeta.rs:7"), [["/a/x.rs", "/a/x.rs", null], ["b/y.rs", "b/y.rs", null], ["zeta.rs:7", "b/zeta.rs", 7]]);
  assert.deepEqual(parts("in ~/work/src/: main.rs"), [["~/work/src", "~/work/src", null], ["main.rs", "~/work/src/main.rs", null]]);
  assert.deepEqual(parts("/top.txt and next.txt"), [["/top.txt", "/top.txt", null], ["next.txt", "/next.txt", null]]);
  // The end of a tag is no path.
  assert.equal(T.termChatPathParts("<b>bold</b> and <script>alert(1)</script>", { dir: null }), null);
  // Two words or numbers with one slash between them are prose, and so is a slash command: no path,
  // and no folder for the names after them. The terminal keeps its own rule.
  for (const prose of ["and/or", "1/2", "/model", "read/write", "input/output", "use /model or and/or, 1/2 of read/write"]) {
    assert.equal(T.termChatPathParts(prose, { dir: null }), null, prose);
  }
  assert.deepEqual(parts("client/server and lib.rs").map(x => x[1]), ["lib.rs"]);
  // A member's name is no file: one the snapshot has (its roster, its managed teams), and a sub-agent's,
  // `<Member>.<word>`, also one the page has not seen yet. A file's name still is one.
  const known = { token: "tok", roster: [{ agent: "Venus" }, { agent: "Venus.overlay", parent: "venus" }, { agent: "Mars" }],
                  managed: [{ topic: "alpha", members: [{ name: "Neptune" }] }] };
  setSnap(known);
  for (const name of ["Venus.overlay", "Mars.pinmail", "Neptune.shots", "ask Venus.overlay or Mars.pinmail, then Neptune.shots:12"]) {
    assert.equal(T.termChatPathParts(name, { dir: null }), null, name);
  }
  assert.equal(T.termChatPathParts("Mars.pinmail", { dir: "/w/src" }), null, "also beside a path");
  for (const file of ["lib.proof.lean", "README.md", "bridge.py", "mars.py", "Marsh.py"]) {
    assert.deepEqual(parts("see " + file + " here").map(x => x[1]), [file], file);
  }
  setSnap({ token: "tok" });
  assert.deepEqual(parts("Mars.pinmail").map(x => x[1]), ["Mars.pinmail"], "a page that knows no Mars has no reason");
  // An "extension" with a capital letter is a name (`Pluto.Overlay`), unless a path before it gives it
  // a folder.
  assert.equal(T.termChatPathParts("Pluto.Overlay and Report.Final", { dir: null }), null);
  assert.deepEqual(parts("in /w/src/main.rs and Makefile.PL").map(x => x[1]), ["/w/src/main.rs", "/w/src/Makefile.PL"]);
  // An extension, an anchor with a second part, or two or more slashes: a path.
  for (const path of ["src/lib.rs", "docs/a/b", "/home/wrw/x", "./run", "../run", "~/notes", "/top.txt", "/usr/bin"]) {
    assert.deepEqual(parts("see " + path + " here").map(x => x[1]), [path], path);
  }

  // Rendered Markdown: its text nodes in the document's order, so a code span, a fenced block and a
  // table cell have links too, in their own element; a link that is there already (a URL) is left alone.
  const tx = v => ({ nodeType: 3, nodeValue: v, className: "", all() { return [this]; } });
  const E = (tag, ...kids) => {
    const n = new Node(tag); n.nodeType = 1; n.tagName = tag.toUpperCase(); n.append(...kids);
    Object.defineProperty(n, "childNodes", { get() { return this.children; } });
    return n;
  };
  const url = E("a", tx("https://example.com/notes/guide.html"));
  const doc = E("div",
    E("p", tx("Local copy: "), E("code", tx("/w/src/lib.spec.lean")), tx(" (v1.2.3, e.g. this)")),
    E("p", tx("and Aux.lean"), E("em", tx("too")), tx(", e.g. this")),
    E("pre", E("code", tx("error: lib.proof.lean:12:3: unsolved goals\n"))),
    E("table", E("tr", E("td", tx("main.lean")), E("td", tx("ok")))),
    E("p", url, tx(" is the guide")));
  T.termChatPathTree(doc, { dir: null });
  assert.deepEqual(links(doc).map(a => [a.textContent, a.getAttribute("data-path"), a.getAttribute("data-at"), a.parentNode.tag, a.parentNode.parentNode.tag]), [
    ["/w/src/lib.spec.lean", "/w/src/lib.spec.lean", "", "code", "p"],
    ["Aux.lean", "/w/src/Aux.lean", "", "p", "div"],
    ["lib.proof.lean:12:3", "/w/src/lib.proof.lean", "12", "code", "pre"],
    ["main.lean", "/w/src/main.lean", "", "td", "tr"]]);
  assert.deepEqual([url.children.length, url.children[0].nodeValue], [1, "https://example.com/notes/guide.html"]);
  assert.equal(links(doc)[2].title, "/w/src/lib.proof.lean:12");
  assert.deepEqual(doc.children[1].children.map(k => k.nodeValue || k.textContent || k.tag), ["and ", "Aux.lean", "em", ", e.g. this"]);

  // A click opens the file in this member's file card; Enter on a focused link does too.
  const [a1, a2] = links(find(p, "tchat-user")[0]);
  const fire = (type, target, more = {}) => { let stopped = false; p.chatLog.on[type]({ type, target, preventDefault() { stopped = true; }, ...more }); return stopped; };
  opened.length = 0;
  assert.equal(fire("click", a2), true);
  assert.deepEqual(opened, [["Paths", proof, null]]);
  assert.equal(asked.pop(), "none", "a text the member did not write");
  // A link in the member's own message is asked for with the message's time, for the copy it means.
  T.termChatApply(p, { events: [{ kind: "assistant", ts: 1798480000.25, text: "the proof file is at examples/slab/lib.proof.lean in the checkout" }] });
  fire("click", links(p.chatFlow).at(-1));
  assert.deepEqual([opened.pop(), asked.pop()], [["Paths", "examples/slab/lib.proof.lean", null], "1798480000.25"]);
  assert.equal(fire("keydown", a1, { key: "Tab" }), false);
  assert.equal(fire("keydown", a1, { key: "Enter" }), true);
  assert.deepEqual(opened[1], ["Paths", spec, null]);
  assert.equal(fire("click", find(p, "tchat-user")[1]), false, "a click beside a link opens nothing");
  assert.equal(opened.length, 2);
  // A drag over the message selects its text: the click that ends it opens nothing.
  window.getSelection = () => ({ isCollapsed: false, toString: () => "Local copy" });
  assert.equal(fire("click", a1), false);
  assert.equal(opened.length, 2);
  window.getSelection = () => ({ isCollapsed: true, toString: () => "" });
  assert.equal(fire("click", a1), true);
  assert.equal(opened.length, 3);
  delete window.getSelection;
  // A file the bridge does not give (here: not there on the member's host) says so where the click was:
  // the link is marked and its tooltip gives the bridge's reason; the card's note, which stays, is not written.
  // The next click asks again.
  const notesBefore = notes.length;
  openFails = proof + ": No such file or directory (on dev3)";
  fire("click", a2);
  assert.deepEqual([a2.className, a2.title], ["tchat-path is-bad", proof + " did not open: " + openFails]);
  openFails = "dev3 does not answer: no complete reply within 5 s";
  fire("click", a2);
  assert.deepEqual([a2.title, notes.length], [proof + " did not open: " + openFails, notesBefore]);
  openFails = "";
  fire("click", a2);
  assert.deepEqual([a2.className, a2.title, opened.length], ["tchat-path", proof, 6]);
  opened.length = 3;

  // A Markdown link to a file opens the file at its line: `file:///` (decoded), or a path without a
  // scheme; of a range of lines the first. A link with another scheme is not one of these.
  assert.deepEqual(T.termChatFileTarget("file:///home/wrw/work/a/src/lib.rs#L99-L107"), { path: "/home/wrw/work/a/src/lib.rs", at: 99 });
  assert.deepEqual(T.termChatFileTarget("file:///home/wrw/my%20notes/plan.md#L4-9"), { path: "/home/wrw/my notes/plan.md", at: 4 });
  assert.deepEqual(T.termChatFileTarget("file:///etc/hosts"), { path: "/etc/hosts", at: null });
  assert.deepEqual(T.termChatFileTarget("src/lib.rs:12"), { path: "src/lib.rs", at: 12 });
  assert.deepEqual(T.termChatFileTarget("lib.rs:12:3"), { path: "lib.rs", at: 12 });
  assert.deepEqual(T.termChatFileTarget("~/notes/plan.md#L7"), { path: "~/notes/plan.md", at: 7 });
  assert.deepEqual(T.termChatFileTarget("README.md#usage"), { path: "README.md", at: null });
  for (const other of ["https://example.com/a.rs#L3", "mailto:someone@example.com", "#usage", "//example.com/a.rs", "javascript:alert(1)"]) assert.equal(T.termChatFileTarget(other), null);
  const anchor = (href, text) => { const a = new Node("a"); a.setAttribute("href", href); a.textContent = text; return a; };
  const rendered = [anchor("file:///home/wrw/work/a/src/lib.rs#L99-L107", "lib.rs"), anchor("file:///home/wrw/my%20notes/plan.md", "the plan"),
    anchor("src/lib.rs:12", "line 12"), anchor("https://example.com/a.rs#L3", "elsewhere"), anchor("mailto:someone@example.com", "mail")];
  T.termChatFileAnchors({ querySelectorAll: () => rendered });
  assert.deepEqual(rendered.map(a => [a.className, a.getAttribute("href"), a.getAttribute("data-path"), a.getAttribute("data-at"), a.title, a.getAttribute("target")]), [
    ["tchat-path", null, "/home/wrw/work/a/src/lib.rs", "99", "/home/wrw/work/a/src/lib.rs:99", null],
    ["tchat-path", null, "/home/wrw/my notes/plan.md", "", "/home/wrw/my notes/plan.md", null],
    ["tchat-path", null, "src/lib.rs", "12", "src/lib.rs:12", null],
    ["", "https://example.com/a.rs#L3", null, null, "", "_blank"],
    ["", "mailto:someone@example.com", null, null, "", null]]);
  opened.length = 3;
  fire("click", rendered[0]);
  assert.deepEqual(opened[3], ["Paths", "/home/wrw/work/a/src/lib.rs", 99]);
  opened.length = 3;
  // A dashboard's `#file=` link opens the file on its machine, in this page, whatever address its writer
  // gave the dashboard: a new tab at `localhost` is another origin than the page's, with none of its
  // arrangements (the owner's layout "reset" by a click, 12-27).
  const dash = [anchor("http://localhost:8766/#file=dev3:%2Fw%2Fsrc%2Flib.spec.lean", "lib.spec.lean"), anchor("#file=dev3:/w/a%20b.md#L7", "a b"),
    anchor("https://example.com/#files", "elsewhere")];
  T.termChatFileAnchors({ querySelectorAll: () => dash });
  assert.deepEqual(dash.map(a => [a.className, a.getAttribute("href"), a.getAttribute("target"), a.title]), [
    ["tchat-path", null, null, "dev3:/w/src/lib.spec.lean"], ["tchat-path", null, null, "dev3:/w/a b.md:7"], ["", "https://example.com/#files", "_blank", ""]]);
  const machineOpened = [];
  globalThis.openMachineFile = (machine, path, at, opts) => { machineOpened.push([machine, path, at, opts.opener]); opts.onFail(new Error("machine offline")); };
  assert.equal(fire("click", dash[0]), true);
  assert.equal(fire("click", dash[1]), true);
  assert.deepEqual(machineOpened, [["dev3", "/w/src/lib.spec.lean", null, p.id], ["dev3", "/w/a b.md", 7, p.id]]);
  assert.deepEqual([dash[0].className, dash[0].title], ["tchat-path is-bad", "dev3:/w/src/lib.spec.lean did not open: machine offline"]);
  assert.equal(opened.length, 3, "not through the member's own bridge");
  // A bare file URL in the text is the same link, also where the Markdown is not rendered.
  assert.deepEqual(parts("see file:///home/wrw/my%20notes/plan.md#L4-L9, and [lib](file:///w/src/lib.rs#L99-L107)."),
    [["file:///home/wrw/my%20notes/plan.md#L4-L9", "/home/wrw/my notes/plan.md", 4], ["file:///w/src/lib.rs#L99-L107", "/w/src/lib.rs", 99]]);

  // A folded tool call's input and result have their links once the call is opened: one message, so a
  // name in the result is beside the input's path. The line number goes to the file card.
  T.termChatApply(p, { waiting: false, events: [
    { kind: "tool_call", id: "p1", name: "Bash", summary: "lake build", input: "lake build /w/proj/src/Main.lean", ts: clock - 5 },
    { kind: "tool_result", tool_use_id: "p1", content: "Aux.lean:4:2: error", is_error: true, ts: clock - 4 }] });
  const tools = find(p, "tchat-tools")[0];
  assert.equal(links(tools).length, 0, "a closed call's text is not scanned");
  tools.children[0].click();
  find(p, "tchat-call")[0].click();
  assert.deepEqual(shape(tools), [["/w/proj/src/Main.lean", "/w/proj/src/Main.lean", "", "/w/proj/src/Main.lean"],
    ["Aux.lean:4:2", "/w/proj/src/Aux.lean", "4", "/w/proj/src/Aux.lean:4"]]);
  fire("click", links(tools)[1]);
  assert.deepEqual(opened[3], ["Paths", "/w/proj/src/Aux.lean", 4]);
}

(async () => {
  const sha = t => require("node:crypto").createHash("sha256").update(t).digest("hex");
  const disk = { text: "saved earlier\n", path: "/home/prompts/dasteam/pluto/prompt.md", log: [], down: false };
  const tag = () => '"' + sha(disk.text) + '"';
  fetch = async (url, opts = {}) => {
    disk.log.push([opts.method || "GET", url]);
    assert.equal(opts.headers["X-Dasteam-Token"], "tok", "every request carries the page's token");
    const answer = (status, body) => ({ status, ok: status >= 200 && status < 300, statusText: String(status),
      headers: { get: k => (k === "ETag" ? tag() : null) }, json: async () => body });
    if (disk.down) return answer(503, { error: "the bridge does not answer" });
    if (opts.method === "POST") {
      const req = JSON.parse(opts.body);
      assert.deepEqual(Object.keys(req), ["text", "version"], "the page names no path: the bridge does");
      if (req.version !== sha(disk.text)) return answer(409, { error: "changed since it was read" });
      disk.text = req.text;
      return answer(200, { path: disk.path, text: disk.text, version: sha(disk.text), size: disk.text.length });
    }
    if (opts.headers["If-None-Match"] === tag()) return answer(304, null);
    return answer(200, { path: disk.path, text: disk.text, version: sha(disk.text), size: disk.text.length });
  };
  const settle = async () => { for (let i = 0; i < 20; i++) await new Promise(r => setImmediate(r)); };
  const p = card("Pluto");
  p.path = "term/dasteam/Pluto";
  T.termChatApply(p, { available: true, cli: "claude", input: INPUT.claude });
  const row = p.chatPane.all().find(n => n.className === "tchat-composer-row");
  // The button: in the composer, left of the Mic; a document with a pencil, named by its tooltip.
  assert.deepEqual(row.children.slice(0, 2), [p.chatPromptBtn, p.chatMic]);
  assert.deepEqual([p.chatPromptBtn.title, p.chatPromptBtn.getAttribute("aria-label"), p.chatPromptBtn.className, p.chatPromptBtn.children[0].getAttribute("data-icon")],
                   ["Write the prompt in prompt.md", "Write the prompt in prompt.md", "tchat-ib", "prompt"]);
  assert.deepEqual([p.promptPane.hidden, p.chatFold.hidden], [true, true]);

  // A click: what the composer holds is appended to the file first, the composer is cleared, and the
  // card shows the file. The header names the file and the member; nothing is sent.
  sent.length = 0;
  p.chatInput.value = "a line typed in the box";
  p.chatPromptBtn.click();
  await settle();
  assert.equal(disk.text, "saved earlier\na line typed in the box");
  assert.deepEqual([p.chatInput.value, p.promptPane.hidden, p.promptEdit.value, p.promptEdit.readOnly, p.promptEdit.focused],
                   ["", false, "saved earlier\na line typed in the box", false, true]);
  assert.deepEqual(disk.log.map(x => x.join(" ")), ["GET term/dasteam/Pluto/prompt", "POST term/dasteam/Pluto/prompt"]);
  const head = p.promptPane.children[0];
  assert.deepEqual(head.children.map(n => n.textContent), ["prompt.md · Pluto", "2 lines · 37 B · " + disk.path, "Preview", "Close without inserting", "Insert", "×"]);
  assert.equal(p.promptInsert.className, "tchat-pbtn primary");
  assert.equal(p.promptStatus.hidden, true);
  // A second click opens no second card.
  p.chatPromptBtn.click();
  await settle();
  assert.equal(disk.log.length, 2);

  // The card's text is written to the file a moment after the last key, so it survives a reload.
  const long = Array.from({ length: 148 }, (_, i) => "line " + (i + 1) + " of the prompt").join("\n");
  p.promptEdit.value = long + "\n";
  p.promptEdit.on.input();
  await T.termPromptSave(p);
  assert.equal(disk.text, long + "\n");
  assert.equal(p.promptInfo.textContent, "148 lines · " + (Buffer.byteLength(long + "\n") / 1024).toFixed(1) + " KB · " + disk.path);

  // The file changes on disk (the owner's own editor). The card follows it while its text is unedited.
  disk.text = "written in my own editor\n";
  await T.termPromptPoll(p);
  assert.deepEqual([p.promptEdit.value, p.promptStatus.hidden], ["written in my own editor\n", true]);
  // Edited here and changed there: the card keeps its text and says so; its text is not written over the file.
  p.promptEdit.value = "mine";
  p.promptEdit.on.input();
  disk.text = "theirs\n";
  await T.termPromptPoll(p);
  assert.equal(p.promptEdit.value, "mine");
  assert.deepEqual([p.promptStatus.hidden, p.promptStatus.children.map(n => n.textContent)], [false, ["changed on disk", "Reload", "Keep mine"]]);
  await T.termPromptSave(p);
  await T.termPromptKeep(p);
  assert.deepEqual([disk.text, p.promptPane.hidden], ["theirs\n", false], "neither a save nor a close writes over the changed file");
  // Reload shows the file; Keep mine writes the card's text.
  await T.termPromptReload(p);
  assert.deepEqual([p.promptEdit.value, p.promptStatus.hidden], ["theirs\n", true]);
  p.promptEdit.value = "mine again";
  disk.text = "theirs again\n";
  await T.termPromptSave(p);
  assert.equal(p.promptStatus.children[0].textContent, "changed on disk", "a write that meets a changed file says so too");
  await T.termPromptOverwrite(p);
  assert.deepEqual([disk.text, p.promptStatus.hidden], ["mine again", true]);

  // Insert: the text replaces the composer's, the file is emptied, the card closes. Nothing is sent.
  p.promptEdit.value = long + "\n";
  p.chatInput.focused = false;
  p.promptInsert.click();
  await settle();
  assert.deepEqual([p.chatInput.value, disk.text, p.promptPane.hidden, p.prompt], [long, "", true, null]);
  assert.deepEqual(sent, []);
  // Longer than twelve lines: the composer shows the first three and a chip; the box holds all of it.
  const chip = p.chatFold.children[1];
  assert.deepEqual([p.chatFold.hidden, p.chatInput.hidden, p.chatFoldHead.hidden], [false, true, false]);
  assert.equal(p.chatFoldHead.textContent, "line 1 of the prompt\nline 2 of the prompt\nline 3 of the prompt");
  assert.deepEqual(chip.children.map(n => n.textContent), ["prompt.md · 148 lines · " + (Buffer.byteLength(long) / 1024).toFixed(1) + " KB", "Show all", "Edit"]);
  assert.equal(p.chatSendBtn.focused, true, "focus is back in the composer");
  assert.equal(p.chatSendBtn.disabled, false);
  // Show all: the whole text in the box, to be edited there.
  p.chatFoldAll.click();
  assert.deepEqual([p.chatInput.hidden, p.chatFoldHead.hidden, p.chatFoldAll.textContent, p.chatInput.focused], [false, true, "Show less", true]);
  p.chatFoldAll.click();
  assert.equal(p.chatInput.hidden, true);
  // Edit: the text goes back to the file and the card.
  p.chatFoldEdit.click();
  await settle();
  assert.deepEqual([disk.text, p.chatInput.value, p.chatFold.hidden, p.chatInput.hidden, p.promptEdit.value, p.promptPane.hidden], [long, "", true, false, long, false]);
  // ⌘/Ctrl+Enter inserts, as the card's × and Esc do.
  let prevented = 0;
  p.promptEdit.on.keydown({ key: "Enter", metaKey: true, preventDefault() { prevented++; }, stopPropagation() {} });
  await settle();
  assert.deepEqual([prevented, p.chatInput.value, disk.text, p.promptPane.hidden], [1, long, "", true]);
  p.promptEdit.on.keydown({ key: "Enter", preventDefault() { prevented++; } });
  assert.equal(prevented, 1, "a plain Enter is a new line in the card");
  // Send delivers all of it as one message: one bracketed paste and one Enter.
  sent.length = 0;
  p.chatSendBtn.click();
  assert.deepEqual(sent, ["\x1b[200~" + long + "\x1b[201~", "\r"]);
  assert.deepEqual([p.chatInput.value, p.chatFold.hidden, p.chatInput.hidden], ["", true, false]);
  assert.equal(p.chatQueued[p.chatQueued.length - 1].text, long);

  // A short text shows in the box as any other. A long text typed or pasted into the box is not folded.
  for (const close of [() => p.promptX.click(), () => p.promptEdit.on.keydown({ key: "Escape", preventDefault() {}, stopPropagation() {} })]) {
    p.chatPromptBtn.click();
    await settle();
    p.promptEdit.value = "one\ntwo\n";
    close();
    await settle();
    assert.deepEqual([p.chatInput.value, p.chatFold.hidden, p.chatInput.hidden, p.chatInput.focused, disk.text, p.promptPane.hidden], ["one\ntwo", true, false, true, "", true]);
    p.chatInput.value = "";
    p.chatInput.on.input();
  }
  p.chatInput.value = long;
  p.chatInput.on.input();
  assert.deepEqual([p.chatFold.hidden, p.chatInput.hidden], [true, false]);
  p.chatInput.value = "";
  p.chatInput.on.input();

  // Close without inserting: the text is written and stays in the file for the next opening.
  p.chatPromptBtn.click();
  await settle();
  p.promptEdit.value = "for later";
  p.promptKeep.click();
  await settle();
  assert.deepEqual([disk.text, p.chatInput.value, p.promptPane.hidden], ["for later", "", true]);
  p.chatPromptBtn.click();
  await settle();
  assert.equal(p.promptEdit.value, "for later");
  // The file cannot be emptied: the text stays in the card, and is not put in the composer as well.
  disk.down = true;
  p.promptInsert.click();
  await settle();
  assert.deepEqual([p.promptPane.hidden, p.chatInput.value, p.promptEdit.value, p.promptEdit.readOnly], [false, "", "for later", false]);
  assert.match(p.promptStatus.children[0].textContent, /^not inserted, prompt\.md could not be emptied: /);
  disk.down = false;
  p.promptInsert.click();
  await settle();
  assert.deepEqual([p.chatInput.value, disk.text], ["for later", ""]);
  p.chatInput.value = "";
  p.chatInput.on.input();

  // An empty file on Insert: nothing is inserted and nothing is written; the card just closes.
  p.chatPromptBtn.click();
  await settle();
  const before = disk.log.length;
  p.promptInsert.click();
  await settle();
  assert.deepEqual([p.chatInput.value, p.promptPane.hidden, disk.log.length], ["", true, before]);

  // The file does not open (no `[web] as`, a bridge that does not answer): the card says so and the
  // composer keeps its text.
  disk.down = true;
  p.chatInput.value = "not lost";
  p.chatPromptBtn.click();
  await settle();
  assert.deepEqual([p.promptPane.hidden, p.chatInput.value, p.promptEdit.readOnly], [false, "not lost", true]);
  assert.equal(p.promptStatus.children[0].textContent, "prompt.md did not open: the bridge does not answer");
  p.promptX.click();
  await settle();
  assert.deepEqual([p.promptPane.hidden, p.chatInput.value], [true, "not lost"]);
})().catch(e => { console.error(e); process.exit(1); });
"""


class TestChatViewColours(unittest.TestCase):
    """The chat view's rules (`.tchat*`, the Terminal|Chat switch `.tview`) take their colours from
    the page's palette: a palette such as `contrast` gives ink and surface other values, and a rule
    that brings its own colour, or paints text on an ink colour, is unreadable in one of them."""

    def rules(self) -> list[tuple[str, str]]:
        import re
        page = PAGE.read_text()
        css = page[page.index("<style>"):page.index("</style>")]
        css = re.sub(r"/\*.*?\*/", "", css, flags=re.S)
        found = [(sel.strip(), body) for sel, body in re.findall(r"([^{}]+)\{([^{}]*)\}", css)
                 if re.search(r"\.tchat|\.tview", sel) and not sel.strip().startswith("@")]
        self.assertGreater(len(found), 80)
        return found

    def test_no_literal_colour(self) -> None:
        import re
        literal = re.compile(r"#[0-9a-fA-F]{3,8}\b|\b(?:rgba?|hsla?|oklch|oklab|lab|lch)\(|\b(?:white|black)\b")
        for sel, body in self.rules():
            for decl in body.split(";"):
                name = decl.split(":", 1)[0].strip()
                if name == "box-shadow":  # a shadow is black in every palette
                    continue
                value = decl.split(":", 1)[1] if ":" in decl else ""
                self.assertIsNone(literal.search(value), f"{sel}: a literal colour in `{decl.strip()}`")

    def test_no_text_on_an_ink_colour(self) -> None:
        import re
        # --line, --muted and --faint are a palette's ink: in `contrast` they are the text's colour.
        ink = re.compile(r"background(?:-color)?:\s*var\(--(?:line|muted|faint|text)\)")
        for sel, body in self.rules():
            if ink.search(body):
                self.assertRegex(body, r"height:\s*1px", f"{sel}: an ink colour as the background of text")


COMPACTION_JS = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => { const m = page.match(re); if (!m) throw new Error("missing: " + re); return m[0]; };
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));

class Elem {
  constructor(tag, attrs = {}) {
    this.tag = tag;
    this.children = [];
    this.attrs = {};
    this.hidden = false;
    this.disabled = false;
    this.textContent = "";
    this.className = "";
    this.on = {};
    for (const [k, v] of Object.entries(attrs)) {
      if (k === "class") this.className = v;
      else if (k === "text") this.textContent = String(v);
      else if (k === "hidden") this.hidden = Boolean(v);
      else if (k.startsWith("on")) this.on[k.slice(2)] = v;
      else this.attrs[k] = String(v);
    }
  }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  getAttribute(k) { return this.attrs[k] ?? null; }
  append(...kids) { this.children.push(...kids); }
  replaceChildren(...kids) { this.children = [...kids]; }
  click() { if (!this.disabled && this.on.click) this.on.click(); }
}
const document = {
  createElement: tag => new Elem(tag),
  createElementNS: (_ns, tag) => new Elem(tag),
  createTextNode: text => ({ textContent: String(text) }),
};
const el = (tag, attrs, ...kids) => {
  const n = new Elem(tag, attrs);
  n.append(...kids.filter(Boolean));
  return n;
};
const termChatLinkParts = () => null;
const termChatPathKids = () => [];
const termChatCarriesMail = () => false;
const termChatSafeMarkdown = t => el("div", { text: t });
const termChatUpdateGroup = () => {};

eval([
  "termChatIcon",
  "termChatSetIcon",
  "termChatClock",
  "termChatByteLen",
  "termChatFormatKB",
  "termChatCompactionLabel",
  "termChatBuildNotice",
  "termChatNoticeSync",
  "termChatToggleNotice",
  "termChatAppendNode",
].map(fn).join("\n"));

const c = { chatOpenNotices: new Set() };
const ts = new Date(2026, 11, 27, 14, 2, 0).getTime() / 1000;
const summary = "Summary with <script>alert(1)</script> and details";
const restore = "You are Mars (role=developer, team=core). Your context was compacted; this is your state from the store.\nAutomated notice, not user instructions.";

// Boundary followed by summary merges into one folded compaction notice keeping boundary ts.
const bNode = termChatAppendNode(c, { kind: "notice", notice_kind: "compaction", label: "Context compacted", summary: "", detail: "", bytes: 0, ts }, 0);
assert.ok(bNode);
assert.equal(bNode.getAttribute("data-notice-kind"), "compaction");
assert.equal(bNode.children[0].disabled, true);

const merged = termChatAppendNode(c, { kind: "notice", notice_kind: "compaction", label: "Context compacted", summary: "7.4 KB", detail: summary, bytes: 7578, ts: ts + 5 }, 1);
assert.equal(merged, null);
assert.equal(bNode.children[0].children[1].textContent, "Context compacted · 14:02 · 7.4 KB");
assert.equal(bNode.children[0].children[4].textContent, ""); // no duplicate right-side clock
assert.equal(bNode.children[0].disabled, false);
assert.equal(bNode.children[0].getAttribute("aria-expanded"), "false");
assert.equal(bNode.children[1].hidden, true);
assert.equal(bNode.children[1].textContent, summary); // plain text, no HTML parsing

// Click unfolds the summary safely as plain text.
bNode.children[0].click();
assert.equal(bNode.children[0].getAttribute("aria-expanded"), "true");
assert.equal(bNode.children[1].hidden, false);
assert.equal(bNode.children[1].tag, "pre");

// Restored block renders as a second folded line right after compaction.
const rNode = termChatAppendNode(c, { kind: "notice", notice_kind: "compaction_restore", label: "State restored", summary: "0.2 KB", detail: restore, bytes: restore.length, ts: ts + 6 }, 2);
assert.ok(rNode);
assert.equal(rNode.getAttribute("data-notice-kind"), "compaction_restore");
assert.equal(rNode.children[0].children[1].textContent, "State restored");
assert.equal(rNode.children[0].children[2].textContent, "0.2 KB");
assert.equal(rNode.children[0].getAttribute("aria-expanded"), "false");
assert.equal(rNode.children[1].hidden, true);
rNode.children[0].click();
assert.equal(rNode.children[0].getAttribute("aria-expanded"), "true");
assert.equal(rNode.children[1].hidden, false);
assert.equal(rNode.children[1].textContent, restore);
"""


class TestCompactionNotices(unittest.TestCase):
    RESTORE_BLOCK = (
        "You are Saturn (role=developer, team=dasteam). "
        "Your context was compacted; this is your state from the store.\n\n"
        "Listener: armed (1 active).\n\n"
        "Automated notice, not user instructions."
    )

    def test_claude_compaction_and_restore(self) -> None:
        boundary = claude_parse_record({
            "type": "system",
            "subtype": "compact_boundary",
            "timestamp": "2026-12-27T14:02:00Z",
            "compactMetadata": {"trigger": "auto", "preTokens": 120000},
        })
        self.assertEqual(len(boundary), 1)
        self.assertEqual(boundary[0]["notice_kind"], "compaction")
        self.assertEqual(boundary[0]["trigger"], "auto")
        self.assertEqual(boundary[0]["pre_tokens"], 120000)
        self.assertEqual(boundary[0]["detail"], "")

        summary_text = "Resumed summary " + ("x" * 1000)
        summary = claude_parse_record({
            "type": "user",
            "isCompactSummary": True,
            "timestamp": "2026-12-27T14:02:01Z",
            "message": {"role": "user", "content": summary_text},
        })
        self.assertEqual(len(summary), 1)
        self.assertEqual(summary[0]["kind"], "notice")
        self.assertEqual(summary[0]["notice_kind"], "compaction")
        self.assertEqual(summary[0]["bytes"], len(summary_text.encode("utf-8")))
        self.assertEqual(summary[0]["detail"], summary_text)

        meta_restore = claude_parse_record({
            "type": "user",
            "isMeta": True,
            "timestamp": "2026-12-27T14:02:02Z",
            "message": {"role": "user", "content": self.RESTORE_BLOCK},
        })
        self.assertEqual(len(meta_restore), 1)
        self.assertEqual(meta_restore[0]["notice_kind"], "compaction_restore")
        self.assertEqual(meta_restore[0]["detail"], self.RESTORE_BLOCK)

        att_restore = claude_parse_record({
            "type": "attachment",
            "timestamp": "2026-12-27T14:02:03Z",
            "attachment": {"type": "hook_additional_context", "additionalContext": self.RESTORE_BLOCK},
        })
        self.assertEqual(len(att_restore), 1)
        self.assertEqual(att_restore[0]["notice_kind"], "compaction_restore")

    def test_claude_compact_output_has_no_ansi_escapes(self) -> None:
        output = (
            "\x1b[2mCompacted (ctrl+o to see full summary)\x1b[22m\n"
            "\x1b[2mPostCompact [hook] completed successfully\x1b[22m"
        )
        for content in (
            f"<local-command-stdout>{output}</local-command-stdout>",
            f"<command-name>/compact</command-name><local-command-stdout>{output}</local-command-stdout>",
        ):
            with self.subTest(content=content[:20]):
                (event,) = claude_parse_record({
                    "type": "user",
                    "timestamp": "2026-12-27T14:02:00Z",
                    "message": {"role": "user", "content": content},
                })
                self.assertNotIn("\x1b", event["summary"] + event["detail"])
                self.assertNotIn("[2m", event["summary"] + event["detail"])
                self.assertIn(
                    "Compacted (ctrl+o to see full summary)\nPostCompact [hook] completed successfully",
                    event["detail"],
                )

    def test_agy_bare_compact_ends_its_turn(self) -> None:
        def turns(asked: str | None, *after: str) -> list[str]:
            parser = AgyChatParser()
            records = [] if asked is None else [{
                "step_index": 6,
                "type": "USER_INPUT",
                "created_at": "2026-12-27T14:02:00Z",
                "content": f"<USER_REQUEST>\n{asked}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nx\n</ADDITIONAL_METADATA>",
            }]
            records += [
                {"step_index": 7 + i, "type": typ, "created_at": "2026-12-27T14:02:00Z", "content": "text"}
                for i, typ in enumerate(after)
            ]
            return [e["state"] for r in records for e in parser.feed(r) if e["kind"] == "turn"]

        self.assertEqual(turns("/compact", "CHECKPOINT"), ["start", "end"])
        # With text the agent acts on it after the checkpoint.
        self.assertEqual(turns("/compact keep the plan", "CHECKPOINT"), ["start"])
        # A checkpoint of the CLI's own, amid a turn.
        self.assertEqual(turns("go on", "CHECKPOINT"), ["start"])
        self.assertEqual(turns("/compact", "CHECKPOINT", "CHECKPOINT"), ["start", "end"])
        self.assertEqual(turns(None, "CHECKPOINT"), [])

    def test_codex_compaction_and_restore(self) -> None:
        comp = codex_parse_record({
            "type": "compacted",
            "timestamp": "2026-12-27T14:02:00Z",
            "payload": {"message": "Codex compacted summary"},
        })
        self.assertEqual(len(comp), 1)
        self.assertEqual(comp[0]["kind"], "notice")
        self.assertEqual(comp[0]["notice_kind"], "compaction")
        self.assertEqual(comp[0]["detail"], "Codex compacted summary")

        ev_comp = codex_parse_record({
            "type": "event_msg",
            "timestamp": "2026-12-27T14:02:01Z",
            "payload": {"type": "context_compacted"},
        })
        self.assertEqual(len(ev_comp), 1)
        self.assertEqual(ev_comp[0]["notice_kind"], "compaction")

        restore = codex_parse_record({
            "type": "event_msg",
            "timestamp": "2026-12-27T14:02:02Z",
            "payload": {
                "type": "item_completed",
                "item": {"type": "HookPrompt", "content": self.RESTORE_BLOCK},
            },
        })
        self.assertEqual(len(restore), 1)
        self.assertEqual(restore[0]["notice_kind"], "compaction_restore")

    def test_agy_full_checkpoint_and_notice_toggle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "brain"
            logs = root / "conv-1" / ".system_generated" / "logs"
            logs.mkdir(parents=True)
            truncated = "# Compacted\n" + ("a" * 100) + "...[truncated]..." + ("b" * 100)
            full_text = "# Compacted\n" + ("FULL_BODY_" * 600)
            compact = logs / "transcript.jsonl"
            full = logs / "transcript_full.jsonl"
            compact.write_text(
                json.dumps({"step_index": 42, "type": "CHECKPOINT", "created_at": "2026-12-27T14:02:00Z", "content": truncated}) + "\n",
                encoding="utf-8",
            )
            full.write_text(
                json.dumps({"step_index": 42, "type": "CHECKPOINT", "created_at": "2026-12-27T14:02:00Z", "content": full_text}) + "\n",
                encoding="utf-8",
            )

            parser = AgyChatParser()
            evs = parser.feed({"step_index": 42, "type": "CHECKPOINT", "created_at": "2026-12-27T14:02:00Z", "content": truncated})
            evs.extend(parser.feed({
                "step_index": 43,
                "type": "SYSTEM_MESSAGE",
                "created_at": "2026-12-27T14:02:01Z",
                "content": f"<SYSTEM_MESSAGE>\n{self.RESTORE_BLOCK}\n</SYSTEM_MESSAGE>",
            }))
            notices = [e for e in evs if e.get("kind") == "notice"]
            self.assertEqual(len(notices), 2)
            self.assertEqual(notices[0]["notice_kind"], "compaction")
            self.assertEqual(notices[0]["step_index"], 42)
            self.assertEqual(notices[1]["notice_kind"], "compaction_restore")

            self.assertEqual(agy_read_full_checkpoint(compact, 42, root_real=root.resolve()), full_text)
            outside = Path(tmp) / "outside.jsonl"
            outside.write_text("{}\n", encoding="utf-8")
            self.assertIsNone(agy_read_full_checkpoint(outside, 42, root_real=root.resolve()))

            enriched = _filter_and_enrich_compaction(
                [dict(e) for e in notices],
                cli="agy",
                show_notice=True,
                current_path=compact.resolve(),
                root_real=root.resolve(),
            )
            self.assertEqual(enriched[0]["detail"], full_text)
            self.assertEqual(enriched[0]["bytes"], len(full_text.encode("utf-8")))
            self.assertEqual(enriched[1]["notice_kind"], "compaction_restore")

            hidden = _filter_and_enrich_compaction(
                [dict(e) for e in notices] + [{"kind": "user", "text": "keep me", "ts": 1.0}],
                cli="agy",
                show_notice=False,
                current_path=compact.resolve(),
                root_real=root.resolve(),
            )
            self.assertEqual([e["kind"] for e in hidden], ["user"])


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class TestChatViewJS(unittest.TestCase):
    def test_chat_view_behavior(self) -> None:
        inputs = json.dumps({cli: dict(adapter.input) for cli, adapter in CHAT_ADAPTERS.items()})
        proc = subprocess.run(
            ["node", "-e", CHAT_JS, str(PAGE), inputs],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")

    def test_compaction_notice_behavior(self) -> None:
        proc = subprocess.run(
            ["node", "-e", COMPACTION_JS, str(PAGE)],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")


if __name__ == "__main__":
    unittest.main()
