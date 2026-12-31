# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The chat view of Grok Build. The records are those of a session of Grok Build 2.0.15, shortened."""

from __future__ import annotations

import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.chat import GROK_CHAT_ADAPTER, GrokChatParser, get_chat_adapter, grok_find_transcript, grok_session_usage
from dasteam.managed import bridge
from dasteam.managed.bridge import TranscriptTail
from dasteam.managed.tokens import _SessionSums
from dasteam.prices import PriceTable

SID = "aee342fc-4298-4724-baa3-6827699d4430"
SLEEP = "call-b8b1ebc2-3014-46b3-8cb2-9f1f5a6b7966-0\nfc_ba834d8a-b086-9655-a0c6-dac714e5e284_0"
FALSE = "call-d6cdc2d5-6a8f-412f-b421-06a41af6aa5f-1\nfc_93eb5ea9-a2c4-90fb-a5de-638d37c8048a_0"
ASK = "call-d65da19e-61aa-47c1-9b6c-76c1852dfd73-8\nfc_87c07a0b-feb5-9b53-bb31-03973fb5b358_0"
# 2026-12-30 21:52 at UTC-8.
SENT = datetime(2026, 12, 31, 5, 52, tzinfo=timezone.utc).timestamp()


def user(text: str) -> dict[str, Any]:
    text = f"<timestamp>Wednesday, Dec 30, 2026, 9:52 PM (UTC-8)</timestamp>\n<user_query>\n{text}\n</user_query>"
    return {"role": "user", "message": {"content": [{"type": "text", "text": text}]}}


def said(text: str) -> dict[str, Any]:
    return {"type": "text", "text": text}


def call(call_id: str, name: str, args: dict[str, Any]) -> dict[str, Any]:
    return {"type": "tool_use", "id": call_id, "name": name, "input": args}


def assistant(*blocks: dict[str, Any]) -> dict[str, Any]:
    return {"role": "assistant", "message": {"content": list(blocks)}}


SLEEP_CALL = call(SLEEP, "Shell", {"command": "sleep 12; echo slept", "description": "Sleep 12 seconds then echo slept", "block_until_ms": 20000})
FALSE_CALL = call(FALSE, "Shell", {"command": "false", "description": "Run false command as requested"})
ASK_CALL = call(ASK, "AskQuestion", {"questions": [{"id": "drink", "prompt": "Tea or coffee?", "options": [
    {"id": "tea", "label": "Tea"}, {"id": "coffee", "label": "Coffee"}]}], "title": "Tea or coffee"})
COMPACTED = {"role": "user", "message": {"content": [{"type": "text", "text":
    "<available_subagent_types>\nAvailable subagent_types and a quick description of what they do:\n- generalPurpose: ...\n</available_subagent_types>"}]}}


def result_blob(call_id: str, name: str, text: str, is_error: bool = False) -> bytes:
    return json.dumps({
        "role": "tool", "content": [{"type": "tool-result", "toolCallId": call_id, "toolName": name, "result": text,
                                     "experimental_content": [{"type": "text", "text": text}]}],
        "id": call_id, "providerOptions": {"cursor": {"highLevelToolCallResult": {"outputDigest": {}, "isError": is_error}}},
    }, separators=(",", ":")).encode()


# A conversation's state: a 32-byte id, then field 5 with 25369 tokens of a window of 256000.
STATE = b"\n\x20" + b"\x81" * 32 + b"\x2a\x08\x08\x99\xc6\x01\x10\x80\xd0\x0f" + b"\xb2\x01\x03ide"


class GrokHome(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.host = Path(tmp.name).resolve() / "agent-host"
        env = mock.patch.dict(os.environ, {"GROK_HOME": str(self.host.parent)})
        env.start()
        self.addCleanup(env.stop)
        self.transcript = self.host / "projects" / "tmp-work" / "agent-transcripts" / SID / f"{SID}.jsonl"
        self.transcript.parent.mkdir(parents=True)
        self.session = self.host / "sessions" / SID
        self.session.mkdir(parents=True)

    def write(self, *recs: dict[str, Any]) -> None:
        """As Grok Build does: the whole transcript, in a new file put in its place."""
        new = self.transcript.with_suffix(".tmp")
        new.write_text("".join(json.dumps(r) + "\n" for r in recs), encoding="utf-8")
        new.replace(self.transcript)

    def store(self, *blobs: bytes, state: bytes = STATE) -> None:
        with closing(sqlite3.connect(self.session / "session.sqlite")) as db, db:
            for table in ("ItemTable", "cursorDiskKV"):
                db.execute(f"CREATE TABLE IF NOT EXISTS {table} (key TEXT UNIQUE ON CONFLICT REPLACE, value BLOB)")
            n = db.execute("SELECT count(*) FROM cursorDiskKV").fetchone()[0]
            for i, blob in enumerate((state, *blobs)):
                db.execute("INSERT INTO cursorDiskKV VALUES (?, ?)", (f"agentKv:blob:{n + i:04x}", blob))
            db.execute("INSERT INTO ItemTable VALUES ('agentHost:sessionManifest', ?)", (json.dumps({"latestRootBlobIdHex": f"{n:04x}"}),))

    def run_turn(self, on: bool) -> None:
        mark = self.session / "grok-started-run"
        mark.write_text("0cb8ad26-a987-4eeb-849f-8aba1ebb4f96") if on else mark.unlink(missing_ok=True)

    def tail(self, **kw: Any) -> TranscriptTail:
        return TranscriptTail(GROK_CHAT_ADAPTER, SID, None, **kw)


def kinds(frames: list[dict[str, Any]]) -> list[str]:
    return [ev["kind"] + (":" + ev["state"] if ev["kind"] == "turn" else "") for f in frames for ev in f.get("events", [])]


class TestGrokTranscript(GrokHome):
    def test_found_by_the_session_id(self) -> None:
        self.assertIs(get_chat_adapter("grok"), GROK_CHAT_ADAPTER)
        self.assertIsNone(grok_find_transcript(SID))
        self.write(user("hi"))
        self.assertEqual(grok_find_transcript(SID), self.transcript)
        for sid in (None, "", "..", "../" + SID, "other"):
            self.assertIsNone(grok_find_transcript(sid))
        outside = self.host.parent / "outside.jsonl"
        outside.write_text("{}\n")
        self.transcript.unlink()
        self.transcript.symlink_to(outside)
        self.assertIsNone(grok_find_transcript(SID))

    def test_messages_and_calls(self) -> None:
        parser = GrokChatParser()
        self.assertEqual(parser.feed(user("Run it")), [{"kind": "user", "text": "Run it", "ts": SENT + 59}])
        text, sleep = parser.feed(assistant(said("I'll run it."), SLEEP_CALL))
        self.assertEqual(text, {"kind": "assistant", "text": "I'll run it.", "ts": None})
        self.assertEqual((sleep["id"], sleep["name"], sleep["summary"], sleep["input"], sleep["waiting"]),
                         (SLEEP, "Shell", "sleep 12; echo slept", "sleep 12; echo slept", False))
        ask = parser.feed(assistant(ASK_CALL))[0]
        self.assertTrue(ask["waiting"])
        self.assertEqual(ask["summary"], "Tea or coffee?")
        self.assertEqual(ask["ask"], [{"header": "", "question": "Tea or coffee?", "multi": False, "options": [
            {"label": "Tea", "description": ""}, {"label": "Coffee", "description": ""}]}])
        self.assertFalse(GROK_CHAT_ADAPTER.supports_ask(ask["ask"]))  # its keys are not verified
        for odd in ({}, {"role": "user"}, {"role": "assistant", "message": {"content": "x"}}, {"type": "turn_ended", "status": "success"}):
            self.assertEqual(parser.feed(odd), [])

    def test_a_message_is_not_dated_after_now(self) -> None:
        with mock.patch("dasteam.adapters.chat.time.time", return_value=SENT + 7):
            self.assertEqual(GrokChatParser().feed(user("hi"))[0]["ts"], SENT + 7)

    def test_a_compaction_repeats_the_last_message(self) -> None:
        parser = GrokChatParser()
        got = [ev for r in (user("one"), COMPACTED, user("one"), user("two"), assistant(said("Hi.")), user("two")) for ev in parser.feed(r)]
        self.assertEqual([ev.get("notice_kind") or ev["text"] for ev in got], ["one", "compaction", "two", "Hi.", "two"])


class TestGrokTail(GrokHome):
    def test_history_with_results_context_and_the_end(self) -> None:
        self.write(user("Run it"), assistant(said("I'll run it."), SLEEP_CALL), assistant(FALSE_CALL), assistant(said("done")))
        self.store(result_blob(SLEEP, "Shell", "exit: 0\nslept\n"), b"\x0a\x02{}", result_blob(FALSE, "Shell", "exit: 1\n"))
        frame = self.tail().poll()[0]
        self.assertTrue(frame["reset"])
        self.assertEqual(kinds([frame]), ["user", "assistant", "tool_call", "tool_call", "assistant", "tool_result", "tool_result", "turn:end"])
        slept, failed = frame["events"][5:7]
        self.assertEqual((slept["tool_use_id"], slept["content"], slept["is_error"], slept["exit"]), (SLEEP, "exit: 0\nslept\n", False, None))
        self.assertEqual((failed["tool_use_id"], failed["is_error"], failed["exit"]), (FALSE, True, 1))
        self.assertEqual(frame["context"], {"tokens": 25369, "window": 256000, "compact_at": 217600, "about": True})

    def test_a_turn_as_it_is_written(self) -> None:
        recs = [user("one"), assistant(said("1"))]
        self.write(*recs)
        self.store()
        tail = self.tail()
        tail.poll()
        self.run_turn(True)
        self.assertEqual(kinds(tail.poll()), ["turn:start"])
        recs += [user("two"), assistant(SLEEP_CALL)]
        self.write(*recs)
        frames = tail.poll()
        # The transcript is another file now, with the same start: only what is new is told.
        self.assertNotIn("reset", frames[0])
        self.assertEqual(kinds(frames), ["user", "tool_call"])
        self.assertIsNotNone(frames[0]["events"][1]["ts"])
        self.store(result_blob(SLEEP, "Shell", "Error: Command failed to spawn: Aborted", True))
        got = tail.poll()[0]["events"]
        self.assertEqual([(ev["tool_use_id"], ev["is_error"], ev["exit"]) for ev in got], [(SLEEP, True, None)])
        # A cancelled turn leaves nothing in the transcript.
        self.run_turn(False)
        self.assertEqual(kinds(tail.poll()), ["turn:end"])
        self.assertEqual(tail.poll(), [])
        # What is read after the end does not start a turn.
        self.write(*recs, assistant(said("late")))
        self.assertEqual(kinds(tail.poll()), ["assistant", "turn:end"])

    def test_an_edited_record_starts_over(self) -> None:
        self.write(user("one"), assistant(SLEEP_CALL))
        tail = self.tail()
        tail.poll()
        self.write(user("one"), assistant(said("I'll run it."), SLEEP_CALL))
        frame = tail.poll()[0]
        self.assertTrue(frame["reset"])
        self.assertEqual(kinds([frame]), ["user", "assistant", "tool_call", "turn:end"])

    def test_a_question_waits_for_its_answer(self) -> None:
        self.run_turn(True)
        self.write(user("ask me"), assistant(ASK_CALL))
        self.store()
        tail = self.tail()
        self.assertTrue(tail.poll()[0]["question"])
        self.store(result_blob(ASK, "AskQuestion", "User questions responses:\nQuestion drink: Selected option(s) tea"))
        self.assertFalse(tail.poll()[0]["question"])

    def test_a_question_ends_with_its_turn(self) -> None:
        self.run_turn(True)
        self.write(user("ask me"), assistant(ASK_CALL))
        tail = self.tail()
        self.assertTrue(tail.poll()[0]["question"])
        self.run_turn(False)
        self.assertFalse(tail.poll()[0]["question"])

    def test_a_compaction_shows_at_once(self) -> None:
        self.write(user("one"), assistant(said("1")))
        tails = [self.tail(), self.tail(show_notice=False)]
        for tail in tails:
            tail.poll()
        (self.session / "grok-compactions").write_text("a3080a67-fbd1-4cb8-9d04-1696f4c205a5\n")
        shown, hidden = (tail.poll() for tail in tails)
        self.assertEqual([ev.get("notice_kind") for f in shown for ev in f["events"]], ["compaction"])
        self.assertEqual(hidden, [])

    def test_unreadable_session_files(self) -> None:
        self.write(user("one"), assistant(SLEEP_CALL))
        for content in (None, b"no database", STATE):
            with self.subTest(content=content):
                db = self.session / "session.sqlite"
                if content is not None:
                    db.write_bytes(content)
                frame = self.tail().poll()[0]
                self.assertEqual((kinds([frame]), frame["context"]), (["user", "tool_call", "turn:end"], None))
        db.unlink()
        self.store(b'{"role":"tool","content":7}', b'{"role":"tool"', state=b"\x2a\xff\xff")
        self.assertIsNone(self.tail().poll()[0]["context"])

    def test_the_first_read_is_bounded(self) -> None:
        self.write(user("one"), assistant(SLEEP_CALL), assistant(FALSE_CALL))
        self.store(result_blob(SLEEP, "Shell", "exit: 0\n"), b"x", b"x", result_blob(FALSE, "Shell", "exit: 0\n"))
        with mock.patch("dasteam.adapters.grok.FIRST_BLOBS", 3):
            got = [ev["tool_use_id"] for ev in self.tail().poll()[0]["events"] if ev["kind"] == "tool_result"]
        self.assertEqual(got, [FALSE])

    def test_the_continuation_of_a_long_transcript(self) -> None:
        recs = [r for i in range(200) for r in (user(f"question {i}"), assistant(said("x" * 50)))]
        self.write(*recs)
        with mock.patch.object(bridge, "CHAT_TAIL_BYTES", 4096), mock.patch.object(bridge, "CHAT_HISTORY_BYTES_MAX", 8192):
            tail = self.tail()
            self.assertTrue(tail.poll()[0]["reset"])
            for i in range(3):
                recs.append(assistant(said(f"more {i}")))
                self.write(*recs)
                frame = tail.poll()[0]
                self.assertNotIn("reset", frame)
                self.assertEqual([ev["text"] for ev in frame["events"] if ev["kind"] == "assistant"], [f"more {i}"])


class TestGrokUsage(GrokHome):
    def test_turns_of_usage_json(self) -> None:
        self.write(user("one"))
        self.assertEqual(grok_session_usage(self.transcript, "high"), [])
        turn = {"turnNumber": 1, "endedAt": "2026-12-31T05:51:29.854060727+00:00", "modelUsage": {"grok-4.7": {
            "inputTokens": 101516, "outputTokens": 354, "cachedReadTokens": 78336, "cacheCreationTokens": 0,
            "reasoningTokens": 256, "totalTokens": 101870, "modelCalls": 4}}}
        (self.session / "usage.json").write_text(json.dumps({"sessionId": SID, "turns": [turn, {"endedAt": None}, 7]}))
        used, = grok_session_usage(self.transcript, "high")
        self.assertEqual((used.model, used.effort, used.new, used.cached, used.written, used.out, used.requests),
                         ("grok-4.7", "high", 23180, 78336, 0, 354, 4))
        sums = _SessionSums(self.transcript, ("t", "Ann"), lambda: grok_session_usage(self.transcript, "high"), PriceTable())
        for _ in range(2):  # read anew each time, counted once
            self.assertTrue(sums.read(used.at - 60))
            self.assertEqual(list(sums.minutes.values()), [[23180, 78336, 0, 0, 354]])
        self.assertTrue(sums.read(used.at + 60))
        self.assertEqual(sums.minutes, {})


if __name__ == "__main__":
    unittest.main()
