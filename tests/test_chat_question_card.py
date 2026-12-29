# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Tests for interactive chat question cards (#11458): parser, answer_keys, bridge guard, relay, and page."""

from __future__ import annotations

import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any
from unittest import mock

from dasteam.adapters.chat import (
    AGY_CHAT_ADAPTER,
    ASK_DESC_MAX,
    ASK_HEADER_MAX,
    ASK_LABEL_MAX,
    ASK_MAX_OPTIONS,
    ASK_MAX_QUESTIONS,
    ASK_QUESTION_MAX,
    CLAUDE_CHAT_ADAPTER,
    CODEX_CHAT_ADAPTER,
    AgyChatParser,
    agy_answer_keys,
    claude_answer_keys,
    claude_parse_record,
    codex_parse_record,
)
from dasteam.config import load_config
from dasteam.managed.bridge import Bridge, _update_pending_questions
from dasteam.managed.team import Managed
from dasteam.store.db import LocalStore

ROOT = Path(__file__).resolve().parents[1]
WEB_PAGE = ROOT / "src" / "dasteam" / "tui" / "web_page.html"


def _extract_page_js() -> str:
    html_text = WEB_PAGE.read_text(encoding="utf-8")
    start = html_text.index("const CHAT_WAIT_TEXT")
    end = html_text.index("// A member's terminal card (docs/dashboard.md")
    return html_text[start:end]


def _single_ask(opts: list[str], *, multi: bool = False, header: str = "Q1", question: str = "Pick one") -> list[dict[str, Any]]:
    return [{
        "header": header,
        "question": question,
        "multi": multi,
        "options": [{"label": label, "description": f"desc {label}"} for label in opts],
    }]


class FakeWS:
    def __init__(self) -> None:
        self.raw_frames: list[dict[str, Any]] = []
        self.ended = threading.Event()

    def send_text(self, text: str) -> None:
        self.raw_frames.append(json.loads(text))

    @property
    def chat_frames(self) -> list[dict[str, Any]]:
        return [f["chat"] for f in self.raw_frames if "chat" in f]

    @property
    def answer_frames(self) -> list[dict[str, Any]]:
        return [f["chat_answer"] for f in self.raw_frames if "chat_answer" in f]


class TestAskParser(unittest.TestCase):
    def test_claude_real_shape(self) -> None:
        rec = {
            "type": "assistant",
            "timestamp": "2026-12-29T19:00:00Z",
            "message": {
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_1",
                    "name": "AskUserQuestion",
                    "input": {
                        "questions": [{
                            "question": "First choice",
                            "header": "Q1",
                            "multiSelect": False,
                            "extra_field": "dropped",
                            "options": [
                                {"label": "One", "description": "1", "extra": 99},
                                {"label": "Two", "description": "2"},
                            ],
                        }],
                        "metadata": {"ignored": True},
                    },
                }],
            },
        }
        evs = claude_parse_record(rec)
        self.assertEqual(len(evs), 1)
        ev = evs[0]
        self.assertTrue(ev["waiting"])
        self.assertEqual(ev["ask"], [{
            "header": "Q1",
            "question": "First choice",
            "multi": False,
            "options": [
                {"label": "One", "description": "1"},
                {"label": "Two", "description": "2"},
            ],
        }])

    def test_agy_real_shape(self) -> None:
        parser = AgyChatParser()
        evs = parser.feed({
            "type": "PLANNER_RESPONSE",
            "step_index": 5,
            "created_at": "2026-12-29T19:00:00Z",
            "tool_calls": [{
                "name": "ask_question",
                "args": {
                    "questions": [{
                        "question": "Choose one color",
                        "options": ["Red", "Blue", "Green"],
                    }],
                },
            }],
        })
        self.assertEqual(len(evs), 1)
        ev = evs[0]
        self.assertTrue(ev["waiting"])
        self.assertEqual(ev["id"], "agy-5-0")
        self.assertEqual(ev["ask"], [{
            "header": "",
            "question": "Choose one color",
            "multi": False,
            "options": [
                {"label": "Red", "description": ""},
                {"label": "Blue", "description": ""},
                {"label": "Green", "description": ""},
            ],
        }])

    def test_hostile_strings_sanitized_and_capped_and_counts_clamped(self) -> None:
        many_questions = [
            {
                "header": f"\x1b[31mH{i}\x1b[0m\n" + ("h" * 200),
                "question": f"Q{i}\x07\t" + ("q" * 900),
                "multiSelect": i == 0,
                "options": [
                    {"label": f"\x1b[32mOpt{j}\x1b[0m " + ("l" * 300), "description": "d" * 900}
                    for j in range(12)
                ],
            }
            for i in range(6)
        ]
        evs = claude_parse_record({
            "type": "assistant",
            "message": {
                "content": [{
                    "type": "tool_use",
                    "id": "toolu_hostile",
                    "name": "AskUserQuestion",
                    "input": {"questions": many_questions},
                }],
            },
        })
        ask = evs[0]["ask"]
        self.assertEqual(len(ask), ASK_MAX_QUESTIONS)
        for q in ask:
            self.assertEqual(len(q["options"]), ASK_MAX_OPTIONS)
            self.assertNotIn("\x1b", q["header"])
            self.assertNotIn("\x07", q["question"])
            self.assertNotIn("\n", q["header"])
            self.assertLessEqual(len(q["header"]), ASK_HEADER_MAX)
            self.assertLessEqual(len(q["question"]), ASK_QUESTION_MAX)
            for opt in q["options"]:
                self.assertNotIn("\x1b", opt["label"])
                self.assertLessEqual(len(opt["label"]), ASK_LABEL_MAX)
                self.assertLessEqual(len(opt["description"]), ASK_DESC_MAX)

    def test_claude_tool_use_result_answers_fallback_for_empty_content(self) -> None:
        rec = {
            "type": "user",
            "timestamp": "2026-12-29T19:01:00Z",
            "message": {
                "content": [{
                    "type": "tool_result",
                    "tool_use_id": "repl_1",
                    "content": "",
                    "is_error": False,
                }],
            },
            "toolUseResult": {
                "questions": [],
                "answers": {"Which transport?": "SSH tunnel from Mac"},
                "annotations": {},
            },
        }
        evs = claude_parse_record(rec)
        self.assertEqual(len(evs), 1)
        self.assertEqual(evs[0]["tool_use_id"], "repl_1")
        self.assertEqual(evs[0]["content"], '"Which transport?"="SSH tunnel from Mac"')

    def test_codex_has_no_ask_and_no_answer_keys(self) -> None:
        evs = codex_parse_record({
            "type": "response_item",
            "payload": {
                "type": "function_call",
                "call_id": "c1",
                "name": "request_user_input",
                "arguments": json.dumps({"questions": [{"question": "Q", "options": [{"label": "A", "description": ""}]}]}),
            },
        })
        self.assertNotIn("ask", evs[0])
        self.assertIsNone(CODEX_CHAT_ADAPTER.answer_keys(_single_ask(["A", "B"]), [0]))
        self.assertFalse(CODEX_CHAT_ADAPTER.supports_ask(_single_ask(["A", "B"])))


class TestAnswerKeys(unittest.TestCase):
    def test_claude_verified_key_table(self) -> None:
        # Single question, single select (k=1)
        self.assertEqual(claude_answer_keys(_single_ask(["Red", "Blue", "Green"]), [1]), ["Down", "Enter"])
        # Single question, free text (n=2, "Mango")
        self.assertEqual(claude_answer_keys(_single_ask(["Apple", "Pear"]), ["Mango"]), ["Down", "Down", "Mango", "Enter"])
        # Single question, multi-select (n=3, [0, 2])
        self.assertEqual(
            claude_answer_keys(_single_ask(["Alpha", "Beta", "Gamma"], multi=True), [[0, 2]]),
            ["Space", "Down", "Down", "Space", "Down", "Down", "Enter"],
        )
        # Multi-question all single-select ([1, 0]) -> trailing confirm Enter
        ask_mq = [
            _single_ask(["One", "Two"], header="Q1", question="First")[0],
            _single_ask(["Yes", "No"], header="Q2", question="Second")[0],
        ]
        self.assertEqual(claude_answer_keys(ask_mq, [1, 0]), ["Down", "Enter", "Enter", "Enter"])

    def test_agy_verified_key_table(self) -> None:
        # Single question, single select (k=1)
        self.assertEqual(agy_answer_keys(_single_ask(["Red", "Blue", "Green"]), [1]), ["Down", "Enter"])
        # Single question, free text (n=2, "Mango") -> Enter before typing
        self.assertEqual(agy_answer_keys(_single_ask(["Apple", "Pear"]), ["Mango"]), ["Down", "Down", "Enter", "Mango", "Enter"])
        # Single question, multi-select (n=3, [0, 2]) -> no Submit row
        self.assertEqual(
            agy_answer_keys(_single_ask(["Alpha", "Beta", "Gamma"], multi=True), [[0, 2]]),
            ["Space", "Down", "Down", "Space", "Enter"],
        )
        # Multi-question all single-select ([1, 0]) -> no trailing confirm Enter
        ask_mq = [
            _single_ask(["One", "Two"], header="Q1", question="First")[0],
            _single_ask(["Yes", "No"], header="Q2", question="Second")[0],
        ]
        self.assertEqual(agy_answer_keys(ask_mq, [1, 0]), ["Down", "Enter", "Enter"])

    def test_unprobed_and_invalid_shapes_return_none(self) -> None:
        ask_single = _single_ask(["A", "B"])
        ask_multi = _single_ask(["A", "B", "C"], multi=True)
        ask_mixed = [
            _single_ask(["A", "B"], multi=True)[0],
            _single_ask(["Yes", "No"])[0],
        ]
        for fn in (claude_answer_keys, agy_answer_keys):
            self.assertIsNone(fn(ask_multi, ["free text"]))
            self.assertIsNone(fn(ask_multi, [[]]))
            self.assertIsNone(fn(ask_multi, [[0, 0]]))
            self.assertIsNone(fn(ask_mixed, [[0], 1]))
            self.assertIsNone(fn(ask_single, [2]))
            self.assertIsNone(fn(ask_single, [-1]))
            self.assertIsNone(fn(ask_single, [True]))
            self.assertIsNone(fn(ask_single, [0, 1]))
            self.assertIsNone(fn(ask_single, ["   "]))
            self.assertIsNone(fn(ask_single, ["bad\nline"]))
            self.assertIsNone(fn(ask_single, ["Enter"]))
        self.assertFalse(CLAUDE_CHAT_ADAPTER.supports_ask(ask_mixed))
        self.assertFalse(AGY_CHAT_ADAPTER.supports_ask(ask_mixed))


class TestBridgeAnswerGuard(unittest.TestCase):
    def _bridge(self, screen: str | None) -> tuple[Bridge, mock.Mock]:
        tmux = mock.Mock(socket="test")
        tmux.screen.return_value = screen
        tmux.send_answer_keys.return_value = True
        b = object.__new__(Bridge)
        b.mg = mock.Mock(tmux=tmux)
        return b, tmux

    def test_sends_keys_when_pending_and_on_screen(self) -> None:
        b, tmux = self._bridge("❯ 1. Red\n  2. Blue\n  3. Green\n")
        ws = FakeWS()
        pending_asks = {"q1": _single_ask(["Red", "Blue", "Green"])}
        ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [1]})
        self.assertTrue(ok)
        tmux.leave_copy_mode.assert_called_once_with("sess")
        tmux.send_answer_keys.assert_called_once_with("sess", ["Down", "Enter"])
        self.assertEqual(ws.answer_frames, [])

    def test_refuses_when_cursor_moved_to_option_2(self) -> None:
        for adapter in (CLAUDE_CHAT_ADAPTER, AGY_CHAT_ADAPTER):
            b, tmux = self._bridge("  1. Red\n❯ 2. Blue\n  3. Green\n")
            ws = FakeWS()
            pending_asks = {"q1": _single_ask(["Red", "Blue", "Green"])}
            ok = b._handle_chat_answer(ws, "sess", adapter, pending_asks, threading.Lock(), {"id": "q1", "answers": [1]})
            self.assertFalse(ok)
            tmux.send_answer_keys.assert_not_called()
            self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": "the dialog was moved: answer in the terminal"}])

    def test_refuses_when_multi_select_has_ticked_box(self) -> None:
        for screen in (
            "❯ 1. [x] Alpha\n  2. [ ] Beta\n  3. [ ] Gamma\n",
            "❯ 1. [ ] Alpha\n  2. [✓] Beta\n  3. [ ] Gamma\n",
        ):
            for adapter in (CLAUDE_CHAT_ADAPTER, AGY_CHAT_ADAPTER):
                b, tmux = self._bridge(screen)
                ws = FakeWS()
                pending_asks = {"q1": _single_ask(["Alpha", "Beta", "Gamma"], multi=True)}
                ok = b._handle_chat_answer(ws, "sess", adapter, pending_asks, threading.Lock(), {"id": "q1", "answers": [[0, 2]]})
                self.assertFalse(ok)
                tmux.send_answer_keys.assert_not_called()
                self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": "the dialog was moved: answer in the terminal"}])

    def test_sends_keys_for_unticked_multi_select_ignoring_scrollback(self) -> None:
        b, tmux = self._bridge("previous line [x] done\n❯ 1. [ ] Alpha\n  2. [ ] Beta\n  3. [ ] Gamma\n")
        ws = FakeWS()
        pending_asks = {"q1": _single_ask(["Alpha", "Beta", "Gamma"], multi=True)}
        ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [[0, 2]]})
        self.assertTrue(ok)
        tmux.send_answer_keys.assert_called_once_with("sess", ["Space", "Down", "Down", "Space", "Down", "Down", "Enter"])
        self.assertEqual(ws.answer_frames, [])

    def test_refuses_when_not_pending(self) -> None:
        b, tmux = self._bridge("1. Red\n2. Blue\n")
        ws = FakeWS()
        ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, {}, threading.Lock(), {"id": "q1", "answers": [0]})
        self.assertFalse(ok)
        tmux.send_answer_keys.assert_not_called()
        self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": "question is no longer pending"}])

    def test_refuses_when_screen_lacks_first_option_label(self) -> None:
        b, tmux = self._bridge("Some unrelated terminal output")
        ws = FakeWS()
        pending_asks = {"q1": _single_ask(["Red", "Blue"])}
        ok = b._handle_chat_answer(ws, "sess", AGY_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [0]})
        self.assertFalse(ok)
        tmux.send_answer_keys.assert_not_called()
        self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": "question dialog is not on screen"}])

    def test_refuses_when_shape_unsupported(self) -> None:
        b, tmux = self._bridge("1. Alpha\n2. Beta\n")
        ws = FakeWS()
        ask_mixed = [_single_ask(["Alpha", "Beta"], multi=True)[0], _single_ask(["Yes", "No"])[0]]
        pending_asks = {"q1": ask_mixed}
        ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [[0], 1]})
        self.assertFalse(ok)
        tmux.send_answer_keys.assert_not_called()
        self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": "unsupported question shape"}])

    def test_update_pending_questions_clears_ask_on_result(self) -> None:
        pending: set[str] = set()
        asks: dict[str, list[dict[str, Any]]] = {}
        _update_pending_questions(pending, [{"kind": "tool_call", "id": "q1", "waiting": True, "ask": _single_ask(["A"])}], asks)
        self.assertIn("q1", pending)
        self.assertIn("q1", asks)
        _update_pending_questions(pending, [{"kind": "tool_result", "tool_use_id": "q1"}], asks)
        self.assertNotIn("q1", pending)
        self.assertNotIn("q1", asks)

    def test_single_question_does_not_sleep(self) -> None:
        b, tmux = self._bridge("❯ 1. Red\n  2. Blue\n")
        ws = FakeWS()
        pending_asks = {"q1": _single_ask(["Red", "Blue"])}
        with mock.patch("dasteam.managed.bridge.time.sleep") as sleep_mock:
            ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [1]})
        self.assertTrue(ok)
        sleep_mock.assert_not_called()
        tmux.send_answer_keys.assert_called_once_with("sess", ["Down", "Enter"])

    def test_multi_question_waits_and_checks_next_screen_before_continuing(self) -> None:
        ask_mq = [
            _single_ask(["One", "Two"], header="Q1", question="First")[0],
            _single_ask(["Yes", "No"], header="Q2", question="Second")[0],
        ]
        for adapter, expected_calls in (
            (CLAUDE_CHAT_ADAPTER, [mock.call("sess", ["Down", "Enter"]), mock.call("sess", ["Enter"]), mock.call("sess", ["Enter"])]),
            (AGY_CHAT_ADAPTER, [mock.call("sess", ["Down", "Enter"]), mock.call("sess", ["Enter"])]),
        ):
            b, tmux = self._bridge(None)
            tmux.screen.side_effect = [
                "❯ 1. One\n  2. Two\n",
                "❯ 1. Yes\n  2. No\n",
            ]
            ws = FakeWS()
            pending_asks = {"q1": ask_mq}
            with mock.patch("dasteam.managed.bridge.time.sleep") as sleep_mock:
                ok = b._handle_chat_answer(ws, "sess", adapter, pending_asks, threading.Lock(), {"id": "q1", "answers": [1, 0]})
            self.assertTrue(ok)
            self.assertEqual(sleep_mock.call_args_list, [mock.call(0.3)] * (len(expected_calls) - 1))
            tmux.leave_copy_mode.assert_called_once_with("sess")
            self.assertEqual(tmux.send_answer_keys.call_args_list, expected_calls)
            self.assertEqual(ws.answer_frames, [])

    def test_multi_question_stops_and_refuses_when_next_question_not_shown(self) -> None:
        ask_mq = [
            _single_ask(["One", "Two"], header="Q1", question="First")[0],
            _single_ask(["Yes", "No"], header="Q2", question="Second")[0],
        ]
        for second_screen, expected_reason in (
            ("❯ 1. One\n  2. Two\n", "question dialog is not on screen"),
            ("  1. Yes\n❯ 2. No\n", "the dialog was moved: answer in the terminal"),
        ):
            b, tmux = self._bridge(None)
            tmux.screen.side_effect = ["❯ 1. One\n  2. Two\n", second_screen]
            ws = FakeWS()
            pending_asks = {"q1": ask_mq}
            with mock.patch("dasteam.managed.bridge.time.sleep") as sleep_mock:
                ok = b._handle_chat_answer(ws, "sess", CLAUDE_CHAT_ADAPTER, pending_asks, threading.Lock(), {"id": "q1", "answers": [1, 0]})
            self.assertFalse(ok)
            sleep_mock.assert_called_once_with(0.3)
            tmux.send_answer_keys.assert_called_once_with("sess", ["Down", "Enter"])
            self.assertEqual(ws.answer_frames, [{"id": "q1", "refused": expected_reason}])


class TestHostedRelayQuestionCard(unittest.TestCase):
    def test_hosted_member_ask_relays_and_answers_on_team_host(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        tpath = Path(tmp.name)
        home, bin_dir = tpath / "home", tpath / "bin"
        home.mkdir()
        bin_dir.mkdir()
        projects = tpath / "claude" / "projects" / "p"
        projects.mkdir(parents=True)
        transcript = projects / "sess1.jsonl"
        transcript.write_text(json.dumps({"type": "user", "message": {"content": "hi"}}) + "\n", encoding="utf-8")

        config = load_config(home=home, allow_unsafe_fs=True)
        config.managed = {"ssh_hosts": ["box"]}
        store = LocalStore(config)
        self.addCleanup(store.close)
        store.create_topic("alpha")
        store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")
        store.add_managed_member(topic="alpha", name="Far", cli="claude", role="developer", cwd="/w",
                                 host="box", start_token="s")
        store.join_session(agent="Far", topics=["alpha"], session_id="sess1", cli="claude", host="box")
        store.touch_turn(session_id="sess1", transcript=str(transcript))

        remote_env = shlex.join(["env", "-u", "DASTEAM_URL", f"DASTEAM_HOME={home}",
                                 f"CLAUDE_CONFIG_DIR={projects.parents[1]}", "sh", "-c"])
        fake_ssh = bin_dir / "ssh"
        fake_ssh.write_text(f'#!/bin/sh\nfor last; do :; done\nexec {remote_env} "$last"\n', encoding="utf-8")
        fake_ssh.chmod(0o755)
        fake_dasteam = bin_dir / "dasteam"
        fake_dasteam.write_text(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {shlex.quote(str(ROOT / "bin/dasteam"))} "$@"\n',
                                encoding="utf-8")
        fake_dasteam.chmod(0o755)

        env = mock.patch.dict(os.environ, {"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"})
        env.start()
        self.addCleanup(env.stop)

        tmux = mock.Mock(socket="dasteam")
        tmux.screen.return_value = "❯ 1. Alpha\n  2. Beta\n"
        tmux.send_answer_keys.return_value = True
        b = object.__new__(Bridge)
        b.store, b.config, b._screens = store, config, {}
        b.mg = Managed(store, config, tmux=tmux, host="local", env={}, dasteam=["dasteam"])

        target = b._chat_target("Far")
        assert target is not None
        adapter, sid, path, remote = target
        ws, stop = FakeWS(), threading.Event()
        pending_asks: dict[str, list[dict[str, Any]]] = {}
        pending_lock = threading.Lock()
        th = threading.Thread(
            target=b._tail_chat,
            args=(ws, stop, "Far", adapter, sid, path),
            kwargs={"remote": remote, "poll_s": 0.02, "pending_asks": pending_asks, "pending_lock": pending_lock},
            daemon=True,
        )
        th.start()

        def cleanup() -> None:
            stop.set()
            th.join(10)

        self.addCleanup(cleanup)

        def wait_until(pred: Any, timeout: float = 15.0) -> bool:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if pred():
                    return True
                time.sleep(0.02)
            return bool(pred())

        self.assertTrue(wait_until(lambda: bool(ws.chat_frames) and ws.chat_frames[0].get("available") is True))
        with transcript.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "type": "assistant",
                "message": {"content": [{
                    "type": "tool_use",
                    "id": "q_remote",
                    "name": "AskUserQuestion",
                    "input": {"questions": [{
                        "header": "Pick",
                        "question": "Which?",
                        "multiSelect": False,
                        "options": [{"label": "Alpha", "description": "A"}, {"label": "Beta", "description": "B"}],
                    }]},
                }]},
            }) + "\n")
        self.assertTrue(wait_until(lambda: "q_remote" in pending_asks), ws.chat_frames)
        # Verify ask + ask_ok travelled through relay.
        ask_evs = [e for f in ws.chat_frames for e in f.get("events", []) if e.get("id") == "q_remote"]
        self.assertTrue(ask_evs)
        self.assertTrue(ask_evs[0].get("ask_ok"))

        # Answer goes to the pane on the team's host.
        ok = b._handle_chat_answer(ws, "far-sess", adapter, pending_asks, pending_lock, {"id": "q_remote", "answers": [1]})
        self.assertTrue(ok)
        tmux.send_answer_keys.assert_called_once_with("far-sess", ["Down", "Enter"])

        # After remote transcript records tool_result (empty content + toolUseResult.answers), answer is refused.
        with transcript.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({
                "type": "user",
                "message": {"content": [{"type": "tool_result", "tool_use_id": "q_remote", "content": "", "is_error": False}]},
                "toolUseResult": {"answers": {"Which?": "Beta"}},
            }) + "\n")
        self.assertTrue(wait_until(lambda: "q_remote" not in pending_asks))
        ok2 = b._handle_chat_answer(ws, "far-sess", adapter, pending_asks, pending_lock, {"id": "q_remote", "answers": [0]})
        self.assertFalse(ok2)
        self.assertEqual(tmux.send_answer_keys.call_count, 1)
        self.assertEqual(ws.answer_frames[-1]["refused"], "question is no longer pending")


@unittest.skipUnless(shutil.which("node"), "node: not available")
class TestQuestionCardPageJS(unittest.TestCase):
    def test_question_card_rendering_messages_refusal_and_inert_state(self) -> None:
        js_src = _extract_page_js()
        harness = r"""
const assert = require("assert");
const vm = require("vm");
function makeEl(tag, attrs, ...kids) {
  const n = {
    tag, className: (attrs && attrs.class) || "", attrs: Object.assign({}, attrs || {}),
    textContent: (attrs && attrs.text) || "", children: [], hidden: Boolean(attrs && attrs.hidden),
    disabled: Boolean(attrs && attrs.disabled), checked: Boolean(attrs && attrs.checked), value: "",
    style: {}, dataset: {},
    onclick: attrs && attrs.onclick, onchange: attrs && attrs.onchange, onkeydown: attrs && attrs.onkeydown,
    setAttribute(k, v) { this.attrs[k] = String(v); },
    getAttribute(k) { return this.attrs[k]; },
    addEventListener() {},
    appendChild(c) { this.children.push(c); return c; },
    remove() {},
    replaceChildren(...cs) { this.children = cs.filter(x => x !== null && x !== undefined); },
    append(...cs) { this.children.push(...cs.filter(x => x !== null && x !== undefined)); },
    focus() {},
  };
  n.children = kids.flat().filter(x => x !== null && x !== undefined);
  return n;
}
function findAll(node, pred, out = []) {
  if (!node || typeof node !== "object") return out;
  if (pred(node)) out.push(node);
  for (const c of node.children || []) findAll(c, pred, out);
  return out;
}
const ctx = {
  console, Math, Date, JSON, Object, Array, Set, Map, String, Number, Boolean, Error,
  document: {
    createElement: t => makeEl(t),
    createElementNS: (_, t) => makeEl(t),
    createTextNode: s => ({ textContent: s }),
    head: null,
  },
  window: { addEventListener() {} },
  localStorage: { getItem() { return null; }, setItem() {}, removeItem() {} },
  setTimeout: () => 0, clearTimeout: () => {}, setInterval: () => 0, clearInterval: () => {},
  TextEncoder,
  Q_PURIFY_OPTS: {},
  el: makeEl,
  termNote: (c, text) => { if (c.note) c.note.textContent = text; },
  termDot: () => {},
  termHeaderLine: () => {},
  cardGlyph: () => makeEl("span"),
  termHold: () => {},
};
ctx.globalThis = ctx;
vm.createContext(ctx);
vm.runInContext(require("fs").readFileSync(process.env.PAGE_JS_PATH, "utf8"), ctx);

function makeCard() {
  const sent = [];
  const c = {
    id: "alpha:Far", name: "Far", view: "chat", chatAvailable: true, chatSynced: true,
    chatFlow: makeEl("div"), chatPane: makeEl("div"), chatWait: makeEl("div", { hidden: true }),
    chatWaitText: makeEl("span"), note: makeEl("div"),
    ws: { readyState: 1, send: s => sent.push(JSON.parse(s)) },
  };
  return { c, sent };
}

// 1. Single-select + free text + terminal bar suppressed while interactive
{
  const { c, sent } = makeCard();
  ctx.termChatApply(c, { reset: true, events: [{
    kind: "tool_call", id: "q1", name: "AskUserQuestion", waiting: true, ask_ok: true,
    ask: [{ header: "Color", question: "Pick one", multi: false, options: [
      { label: "Red", description: "warm" }, { label: "Blue", description: "cool" },
    ] }],
  }], waiting: true, wait_reason: "question" });
  assert.strictEqual(c.chatWait.hidden, true);
  const btns = findAll(c.chatFlow, n => n.tag === "button" && n.className.split(" ").includes("tchat-ask-opt"));
  assert.strictEqual(btns.length, 2);
  btns[1].onclick();
  assert.deepStrictEqual(sent.pop(), { chat_answer: { id: "q1", answers: [1] } });
  const input = findAll(c.chatFlow, n => n.className === "tchat-ask-free")[0];
  input.value = "Mango";
  findAll(c.chatFlow, n => n.className === "tchat-ask-submit")[0].onclick();
  assert.deepStrictEqual(sent.pop(), { chat_answer: { id: "q1", answers: ["Mango"] } });

  // Refusal displays alert on card
  ctx.termChatAskRefusedApply(c, { id: "q1", refused: "question dialog is not on screen" });
  const refused = findAll(c.chatFlow, n => n.className === "tchat-ask-refused");
  assert.strictEqual(refused.length, 1);
  assert.ok(refused[0].textContent.includes("question dialog is not on screen"));

  // Tool result makes card inert and shows chosen answer
  ctx.termChatApply(c, { events: [{ kind: "tool_result", tool_use_id: "q1", content: '"Pick one"="Blue"' }], waiting: false, wait_reason: null });
  const card = findAll(c.chatFlow, n => n.className.includes("tchat-ask"))[0];
  assert.ok(card.className.includes("is-inert"));
  assert.strictEqual(findAll(card, n => n.tag === "button").length, 0);
  assert.strictEqual(findAll(card, n => n.className === "tchat-ask-answer")[0].textContent, '"Pick one"="Blue"');
}

// 2. Multi-select checkboxes + Submit
{
  const { c, sent } = makeCard();
  ctx.termChatApply(c, { reset: true, events: [{
    kind: "tool_call", id: "q2", name: "AskUserQuestion", waiting: true, ask_ok: true,
    ask: [{ header: "Tags", question: "Pick tags", multi: true, options: [
      { label: "Alpha", description: "" }, { label: "Beta", description: "" }, { label: "Gamma", description: "" },
    ] }],
  }], waiting: true, wait_reason: "question" });
  const cbs = findAll(c.chatFlow, n => n.tag === "input" && n.attrs.type === "checkbox");
  const submit = findAll(c.chatFlow, n => n.className === "tchat-ask-submit")[0];
  assert.strictEqual(cbs.length, 3);
  assert.strictEqual(submit.disabled, true);
  cbs[2].checked = true; cbs[2].onchange();
  cbs[0].checked = true; cbs[0].onchange();
  assert.strictEqual(submit.disabled, false);
  submit.onclick();
  assert.deepStrictEqual(sent.pop(), { chat_answer: { id: "q2", answers: [[0, 2]] } });
}

// 3. Multi-question single-select
{
  const { c, sent } = makeCard();
  ctx.termChatApply(c, { reset: true, events: [{
    kind: "tool_call", id: "q3", name: "AskUserQuestion", waiting: true, ask_ok: true,
    ask: [
      { header: "Q1", question: "First", multi: false, options: [{ label: "One", description: "" }, { label: "Two", description: "" }] },
      { header: "Q2", question: "Second", multi: false, options: [{ label: "Yes", description: "" }, { label: "No", description: "" }] },
    ],
  }], waiting: true, wait_reason: "question" });
  const btns = findAll(c.chatFlow, n => n.tag === "button" && n.className.split(" ").includes("tchat-ask-opt"));
  const submit = findAll(c.chatFlow, n => n.className === "tchat-ask-submit")[0];
  assert.strictEqual(submit.disabled, true);
  btns[1].onclick();
  assert.strictEqual(submit.disabled, true);
  btns[2].onclick();
  assert.strictEqual(submit.disabled, false);
  submit.onclick();
  assert.deepStrictEqual(sent.pop(), { chat_answer: { id: "q3", answers: [1, 0] } });
}

// 4. Unsupported shape (ask_ok: false) renders read-only with terminal note and bar shown
{
  const { c } = makeCard();
  ctx.termChatApply(c, { reset: true, events: [{
    kind: "tool_call", id: "q4", name: "AskUserQuestion", waiting: true, ask_ok: false,
    ask: [{ header: "Mixed", question: "Pick", multi: true, options: [{ label: "A", description: "" }] }],
  }], waiting: true, wait_reason: "question" });
  assert.strictEqual(c.chatWait.hidden, false);
  assert.strictEqual(findAll(c.chatFlow, n => n.tag === "button").length, 0);
  assert.ok(findAll(c.chatFlow, n => n.className === "tchat-ask-note")[0].textContent.includes("terminal"));
}
console.log("OK");
"""
        with tempfile.TemporaryDirectory() as tmpdir:
            js_path = Path(tmpdir) / "page.js"
            js_path.write_text(js_src, encoding="utf-8")
            env = dict(os.environ, PAGE_JS_PATH=str(js_path))
            res = subprocess.run(["node", "-"], input=harness, env=env, capture_output=True, text=True, check=False)
        self.assertEqual(res.returncode, 0, f"stdout={res.stdout}\nstderr={res.stderr}")
        self.assertIn("OK", res.stdout)


if __name__ == "__main__":
    unittest.main()
