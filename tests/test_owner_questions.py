# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Questions for the owner: the record (store), `msg ask-owner`, and the dashboard's cards and answer."""

from __future__ import annotations

import http.client
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from contextlib import redirect_stderr, redirect_stdout
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest import mock

from dasteam.adapters.base import without_agent_identity
from dasteam.config import load_config
from dasteam.daemon.server import start_daemon
from dasteam.msg.cli import run_cli as msg_cli
from dasteam.store.client import RemoteStore
from dasteam.store.db import LocalStore
from dasteam.store.questions import MAX_PARAGRAPH_CHARS
from dasteam.tui.web import LOCAL_HOSTS, SEND_MAX, Dashboard, make_handler
from dasteam.util import EX_USAGE, Conflict, NotFound, UsageError

ROOT = Path(__file__).resolve().parents[1]
BIN_MSG = ROOT / "bin" / "msg"
PAGE = ROOT / "src/dasteam/tui/web_page.html"

# The page's question cards on a small DOM: `canvas` holds the columns' cards, `show` renders a snapshot's questions.
QUESTION_DOM = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const fn = name => page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const konst = name => page.match(new RegExp("^const " + name + " = .*$", "m"))[0].replace("const", "var");
class Node {
  constructor(tag) { Object.assign(this, { tag, children: [], parentNode: null, hidden: false, style: {}, dataset: {}, disabled: false }); const set = new Set();
    this.classList = { add: c => set.add(c), remove: c => set.delete(c), contains: c => set.has(c), toggle: (c, v) => { v ? set.add(c) : set.delete(c); } }; }
  append(...kids) { for (const k of kids) { k.remove(); k.parentNode = this; this.children.push(k); } }
  insertBefore(k, ref) { k.remove(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
  replaceChildren(...kids) { for (const k of [...this.children]) k.remove(); this.append(...kids); }
  all() { return this.children.flatMap(k => [k, ...k.all()]); }
  contains(n) { return this === n || this.all().includes(n); }
  querySelectorAll(sel) { const id = (sel.match(/data-qid="(\d+)"/) || [])[1];
    return this.all().filter(n => id ? n.dataset.qid === id && !(sel.includes(":disabled") && n.disabled) : n.tag === sel); }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  getBoundingClientRect() { return { height: 70 }; }
  scrollIntoView() { this.scrolled = (this.scrolled || 0) + 1; }
  focus() { document.activeElement = this; }
  setSelectionRange(a, b) { this.range = [a, b]; }
}
const el = (tag, attrs, ...kids) => { const n = new Node(tag);
  for (const [k, v] of Object.entries(attrs || {})) if (k.startsWith("data-q")) n.dataset[k.slice(5)] = String(v); else if (k === "text" || k === "disabled") n[k] = v;
  n.append(...kids.flat(Infinity).filter(k => k instanceof Node)); return n; };
const ids = {}, main = new Node("main"), hidden = ids["area-hidden"] = new Node("div"), header = new Node("header");
for (const id of ["qbtn", "qbadge", "sec-team", "sec-prs", "sec-tasks", "sec-alerts"]) ids[id] = new Node("div");
const document = { title: "dasteam", activeElement: null, getElementById: id => ids[id], querySelector: q => q === "header" ? header : main };
const setText = (id, t) => { ids[id].text = t; }, age = s => `${s}s`, md = t => [t], taskCard = t => t, narrowLayout = () => phone, setPopup = () => {};
const term = { cards: new Map([["term:t/ada", { box: new Node("section") }]]) };
let snap = null, phone = false, activePopup = null, canvas = [["team", "prs"], ["tasks", "term:t/ada", "alerts"]];
eval(["termId", "quest", "PAGE_TITLE"].map(konst).join("\n") + "\n"
     + ["questionGroups", "questionKey", "questionsNew", "questionCard", "questionsOpen", "renderQuestions", "questionPlace", "questionsReveal",
        "layoutOrder", "setChildren", "layoutColumn", "cardNode", "applyLayout"].map(fn).join("\n"));
const place = () => applyLayout(questionPlace({ phone, cols: canvas.map((c, i) => ({ id: i, width: 400, cards: c.map(id => ({ id, h: null })) })) }, questionsOpen(snap)));
const show = questions => { snap = { t: 100, tasks: [], questions }; renderQuestions(snap); place(); };
const shape = () => main.children.map(w => w._box.children.map(n => n._cardId));
const ask = (id, asker, created_at, more = {}) => ({ id, asker, created_at, topic: "t", text: "Ship?", options: ["yes", "no"], state: "waiting_owner", thread: [], ...more });
"""


def _home(root: Path, owner: str | None = "Wolf") -> Path:
    home = root / "dasteam"
    home.mkdir(parents=True, exist_ok=True)
    web = '[web]\nlisten = "127.0.0.1:0"\n' + (f'as = "{owner}"\n' if owner else "")
    (home / "config.toml").write_text(web, encoding="utf-8")
    return home


class TestOwnerQuestionStore(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = _home(Path(self.tmp.name))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t1")
        self.store.create_topic("t2")
        self.store.join_session(session_id="p", agent="Priam", topics=["t1"], role="manager")
        self.store.join_session(session_id="h", agent="Hector", topics=["t1"])
        self.store.join_session(session_id="hs", agent="Hector.sub", topics=["t1"], status="a task")
        self.store.join_session(session_id="o", agent="Other", topics=["t2"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_ask_records_one_question_addressed_to_the_owner(self) -> None:
        task = self.store.add_task(topic="t1", title="land it", owner="Hector", assigner="Priam")
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship the change?\nIt moves the API.",
                                 task_id=task["id"])
        self.assertEqual((q["state"], q["asker"], q["owner"], q["topic"], q["options"], q["task_id"]),
                         ("waiting_owner", "Hector", "Wolf", "t1", ["yes", "no"], task["id"]))
        self.assertEqual(q["thread"], [])
        self.assertEqual(q["text"], "Ship the change?\nIt moves the API.")
        # The question is the message: its text is stored once, in the mail to the owner.
        [m] = self.store.read_messages([q["id"]])
        self.assertEqual((m["kind"], m["sender_disp"], m["to"], m["subject"], m["body"], m["task_id"]),
                         ("owner_question", "Hector", ["Wolf"], "Ship the change?", q["text"], task["id"]))
        cols = {r["name"] for r in self.store.query_sql("SELECT name FROM pragma_table_info('owner_questions')")}
        self.assertFalse(cols & {"text", "body", "subject", "asker", "topic"})
        self.assertEqual([x["id"] for x in self.store.owner_questions()], [q["id"]])
        other = self.store.ask_owner(topic="t1", sender="Hector.sub", text="Which one?", options=["A", "b", " c "])
        self.assertEqual(other["options"], ["A", "b", "c"])
        self.assertEqual([x["id"] for x in self.store.owner_questions(to="wolf")], [q["id"], other["id"]])  # oldest first
        self.assertEqual(self.store.owner_questions(to="Priam"), [])
        self.assertEqual(self.store.owner_questions(topics=["t2"]), [])

    def test_ask_refusals(self) -> None:
        for kw, why in (
            ({"text": "  "}, "empty"),
            ({"text": "x" * (self.cfg.inline_body_limit + 1)}, "too long"),
            ({"text": "?", "options": ["yes", "Yes"]}, "duplicate option"),
            ({"text": "?", "options": ["", "no"]}, "empty option"),
            ({"text": "?", "options": ["x" * 41]}, "long option"),
            ({"text": "?", "options": [str(i) for i in range(9)]}, "too many options"),
            ({"text": "?", "task_id": 999}, "no such task"),
        ):
            with self.subTest(why), self.assertRaises(UsageError):
                self.store.ask_owner(topic="t1", sender="Hector", **kw)
        with self.assertRaises(UsageError):  # the owner does not ask itself
            self.store.ask_owner(topic="t1", sender="Wolf", text="?")
        with self.assertRaises(UsageError):  # a member posts only into a team it has joined
            self.store.ask_owner(topic="t2", sender="Hector", text="?")
        self.assertEqual(self.store.owner_questions(state="all"), [])

    def test_ask_and_reply_preserve_newlines_and_normalize_crlf(self) -> None:
        body = "**Decision:** Ship v2?\r\n\r\n- Keeps API compat\r\n- Drops legacy flag\r\n\r\nDefault: **yes**"
        expected = body.replace("\r\n", "\n")
        q = self.store.ask_owner(topic="t1", sender="Hector", text=body)
        self.assertEqual(q["text"], expected)
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Line 1\r\nLine 2")
        rep_body = "Updated numbers:\r\n\r\n- Latency: `12ms`\r\n- Memory: `-8%`"
        res = self.store.reply_owner_question(question_id=q["id"], by="Hector", text=rep_body)
        self.assertEqual(res["thread"][0]["text"], "Line 1\nLine 2")
        self.assertEqual(res["thread"][1]["text"], rep_body.replace("\r\n", "\n"))

    def test_long_unbroken_paragraph_refused_in_ask_and_reply(self) -> None:
        self.assertEqual(MAX_PARAGRAPH_CHARS, 400)
        long_single = "word " * 85  # 425 chars unbroken
        long_wrapped = "\n".join(["word " * 17 for _ in range(5)])  # >400 chars with no blank/bullet break
        with self.assertRaises(UsageError) as ctx:
            self.store.ask_owner(topic="t1", sender="Hector", text=long_single)
        self.assertEqual(len(str(ctx.exception).splitlines()), 1)
        self.assertIn("400", str(ctx.exception))
        with self.assertRaises(UsageError) as ctx_wrap:
            self.store.ask_owner(topic="t1", sender="Hector", text=long_wrapped)
        self.assertIn("400", str(ctx_wrap.exception))

        # Exact boundary (400 chars) is never refused.
        short_400 = "a" * MAX_PARAGRAPH_CHARS
        q_short = self.store.ask_owner(topic="t1", sender="Hector", text=short_400)
        self.assertEqual(len(q_short["text"]), MAX_PARAGRAPH_CHARS)

        # Structured multi-line markdown well over 400 chars total is allowed.
        structured = "\n".join([
            "**Decision:** Enable strict queue validation before the next release?",
            "",
            "- Context bullet one explaining the migration impact across three services cleanly.",
            "- Context bullet two noting that nightly CI already passes under strict mode.",
            "- Context bullet three citing `allegro:/tmp/report.md#L12` for full timings.",
            "",
            "Options:",
            "- **strict**: enables fail-fast validation now; requires fixing 2 legacy manifests.",
            "- **soft**: keeps warning-only mode; ships today, leaves latent failures until next sprint.",
            "",
            "```python",
            "x = " + ("1 + " * 120) + "1  # fenced code block > 400 chars is exempt",
            "```",
            "",
            "Default: **strict**.",
        ])
        self.assertGreater(len(structured), MAX_PARAGRAPH_CHARS)
        q = self.store.ask_owner(topic="t1", sender="Hector", text=structured, options=["strict", "soft"])
        self.assertEqual(q["text"], structured)

        # Reply is held to the exact same 400-char unbroken paragraph rule.
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="More detail?")
        with self.assertRaises(UsageError) as ctx_rep:
            self.store.reply_owner_question(question_id=q["id"], by="Hector", text=long_single)
        self.assertEqual(len(str(ctx_rep.exception).splitlines()), 1)
        self.assertIn("400", str(ctx_rep.exception))
        with self.assertRaises(UsageError):
            self.store.reply_owner_question(question_id=q["id"], by="Hector", text=long_wrapped)
        ok_rep = self.store.reply_owner_question(question_id=q["id"], by="Hector", text="b" * MAX_PARAGRAPH_CHARS)
        self.assertEqual(ok_rep["state"], "waiting_owner")
        ok_rep2 = self.store.reply_owner_question(question_id=q["id"], by="Hector", text=structured)
        self.assertEqual(ok_rep2["thread"][-1]["text"], structured)

        # Optionless monitor notices remain exempt from prose-paragraph refusal.
        mon_q = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text=long_single, options=[], subject="pane")
        self.assertEqual(mon_q["options"], [])

    def test_ask_needs_a_named_owner(self) -> None:
        cfg = load_config(home=_home(Path(self.tmp.name) / "noowner", owner=None), allow_unsafe_fs=True)
        store = LocalStore(cfg)
        try:
            store.create_topic("t1")
            store.join_session(session_id="h", agent="Hector", topics=["t1"])
            with self.assertRaisesRegex(UsageError, r"\[web\] as"):
                store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
        finally:
            store.close()

    def test_answer_closes_it_and_mails_the_decision_to_the_asker(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
        before = self.store.unread(agent="Hector", topics=["t1"])["actionable_count"]
        with self.assertRaises(UsageError):  # only the owner answers
            self.store.answer_owner_question(question_id=q["id"], by="Priam", choice="yes")
        with self.assertRaises(UsageError):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="maybe")
        with self.assertRaises(UsageError):  # an answer is an option; text alone is a follow-up
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="", text="why?")
        with self.assertRaises(NotFound):
            self.store.answer_owner_question(question_id=q["id"] + 1000, by="Wolf", choice="yes")
        res = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="YES", text="but tag it first")
        self.assertEqual((res["state"], res["choice"], res["closed_by"]), ("answered", "yes", "Wolf"))
        [reply] = self.store.read_messages([res["reply_id"]])
        self.assertEqual((reply["kind"], reply["sender_disp"], reply["to"], reply["reply_to"], reply["topic"]),
                         ("decision", "Wolf", ["Hector"], q["id"], "t1"))
        self.assertEqual(reply["body"], "yes\n\nbut tag it first")
        self.assertEqual(res["answer"], reply["body"])  # read through the reply: no second copy
        self.assertEqual(self.store.unread(agent="Hector", topics=["t1"])["actionable_count"], before + 1)
        self.assertEqual(self.store.owner_questions(), [])
        with self.assertRaises(Conflict):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="no")
        with self.assertRaises(Conflict):
            self.store.withdraw_owner_question(question_id=q["id"], by="Hector", reason="moot")
        self.assertEqual(len(self.store.get_thread(q["id"])), 2)  # one answer, nothing more
        [entry] = res["thread"]
        self.assertEqual((entry["id"], entry["author"], entry["text"]), (reply["id"], "owner", reply["body"]))

    def test_follow_up_keeps_it_open_and_mails_the_asker(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
        before = self.store.unread(agent="Hector", topics=["t1"])["actionable_count"]
        with self.assertRaises(UsageError):  # only the owner asks back
            self.store.follow_up_owner_question(question_id=q["id"], by="Priam", text="why?")
        with self.assertRaises(UsageError):
            self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="  ")
        with self.assertRaises(NotFound):
            self.store.follow_up_owner_question(question_id=q["id"] + 1000, by="Wolf", text="why?")
        res = self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Which release?")
        self.assertEqual((res["state"], res["choice"], res["reply_id"]), ("waiting_agent", None, None))
        [entry] = res["thread"]
        [m] = self.store.read_messages([entry["id"]])
        self.assertEqual((m["kind"], m["sender_disp"], m["to"], m["reply_to"], m["body"], m["priority"]),
                         ("question", "Wolf", ["Hector"], q["id"], "Which release?", "normal"))
        self.assertEqual((entry["author"], entry["who"], entry["text"]), ("owner", "Wolf", "Which release?"))
        self.assertEqual(self.store.unread(agent="Hector", topics=["t1"])["actionable_count"], before + 1)
        self.assertEqual([x["id"] for x in self.store.owner_questions()], [q["id"]])  # still open
        # A second follow-up while it waits on the agent is fine; Yes/No still closes it.
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="And which branch?")
        res = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="no")
        self.assertEqual((res["state"], len(res["thread"])), ("answered", 3))
        with self.assertRaises(Conflict):
            self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="later?")

    def test_reply_flips_the_state_back_to_the_owner(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector.sub", text="Which approach?", options=["A", "B"])
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="What does B cost?")
        for by in ("Priam", "Other", "Wolf", "Hector.other"):
            with self.subTest(by=by), self.assertRaises(UsageError):
                self.store.reply_owner_question(question_id=q["id"], by=by, text="it costs a day")
        with self.assertRaises(UsageError):
            self.store.reply_owner_question(question_id=q["id"], by="Hector.sub", text=" ")
        with self.assertRaises(NotFound):
            self.store.reply_owner_question(question_id=q["id"] + 1000, by="Hector.sub", text="x")
        res = self.store.reply_owner_question(question_id=q["id"], by="Hector.sub", text="A day of work.")
        self.assertEqual(res["state"], "waiting_owner")
        follow, reply = res["thread"]
        [m] = self.store.read_messages([reply["id"]])
        self.assertEqual((m["kind"], m["sender_disp"], m["to"], m["reply_to"], m["body"]),
                         ("reply", "Hector.sub", ["Wolf"], q["id"], "A day of work."))
        self.assertEqual([(e["author"], e["who"]) for e in res["thread"]], [("owner", "Wolf"), ("agent", "Hector.sub")])
        # The parent may reply too; a sub-agent that is gone gets the next follow-up through its parent.
        self.store.reply_owner_question(question_id=q["id"], by="Hector", text="Also: B needs a migration.")
        self.store.leave_session(session_id="hs", done_status="[DONE] finished")
        res = self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Who does it?")
        [m] = self.store.read_messages([res["thread"][-1]["id"]])
        self.assertEqual(m["to"], ["Hector"])
        res = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="a")
        self.assertEqual((res["state"], res["choice"]), ("answered", "A"))
        with self.assertRaises(Conflict):
            self.store.reply_owner_question(question_id=q["id"], by="Hector", text="late")

    def test_withdraw_by_the_asker_or_its_parent(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector.sub", text="Ship it?")
        for by in ("Priam", "Other", "Wolf", "Hector.other"):
            with self.subTest(by=by), self.assertRaises(UsageError):
                self.store.withdraw_owner_question(question_id=q["id"], by=by, reason="answered in chat")
        with self.assertRaises(UsageError):
            self.store.withdraw_owner_question(question_id=q["id"], by="Hector", reason=" ")
        with self.assertRaises(NotFound):
            self.store.withdraw_owner_question(question_id=q["id"] + 1000, by="Hector", reason="x")
        res = self.store.withdraw_owner_question(question_id=q["id"], by="Hector", reason="answered in chat")
        self.assertEqual((res["state"], res["closed_by"], res["reason"], res["answer"]),
                         ("withdrawn", "Hector", "answered in chat", None))
        [note] = self.store.read_messages([res["reply_id"]])
        self.assertEqual((note["to"], note["reply_to"], note["priority"]), (["Wolf"], q["id"], "fyi"))
        with self.assertRaises(Conflict):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="yes")
        own = self.store.ask_owner(topic="t1", sender="Hector", text="Again?")
        self.assertEqual(self.store.withdraw_owner_question(question_id=own["id"], by="Hector", reason="later")["state"],
                         "withdrawn")
        self.assertEqual([x["state"] for x in self.store.owner_questions(state="all")], ["withdrawn", "withdrawn"])
        with self.assertRaises(UsageError):
            self.store.owner_questions(state="pending")

    def test_optionless_question_owner_dismiss_and_refusals(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text="Hector waiting at permission prompt",
                                 options=[], subject="Hector (claude, host dev3) waiting at a permission prompt since 17:05 PST")
        priam_before = self.store.unread(agent="Priam", topics=["t1"])["actionable_count"]
        hector_before = self.store.unread(agent="Hector", topics=["t1"])["actionable_count"]
        mon_before = self.store.unread(agent="dasteam.monitor", topics=["t1"])["actionable_count"]

        # Non-owner cannot dismiss or withdraw an optionless question.
        for by in ("Priam", "Hector", "Other"):
            with self.subTest(by=by):
                with self.assertRaises(UsageError):
                    self.store.answer_owner_question(question_id=q["id"], by=by, choice="OK")
                with self.assertRaises(UsageError):
                    self.store.answer_owner_question(question_id=q["id"], by=by, choice="Dismiss")
                with self.assertRaises(UsageError):
                    self.store.withdraw_owner_question(question_id=q["id"], by=by, reason="nope")

        # Owner cannot answer with non-OK/non-dismiss choice, follow up, or discuss an optionless question.
        with self.assertRaises(UsageError):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="yes")
        with self.assertRaises(UsageError):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="", text="note")
        with self.assertRaises(UsageError):
            self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="why?")
        with self.assertRaises(UsageError):
            self.store.discuss_owner_question(question_id=q["id"], by="Wolf")

        # Owner closes via answer_owner_question(choice="OK") -> closes as withdrawn, passive fyi to owner only.
        res = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="OK")
        self.assertEqual((res["state"], res["choice"], res["closed_by"], res["reason"]),
                         ("withdrawn", None, "Wolf", "dismissed by owner"))
        [reply] = self.store.read_messages([res["reply_id"]])
        self.assertEqual((reply["kind"], reply["priority"], reply["sender_disp"], reply["to"], reply["reply_to"]),
                         ("withdrawn", "fyi", "Wolf", ["Wolf"], q["id"]))
        self.assertEqual(self.store.unread(agent="Priam", topics=["t1"])["actionable_count"], priam_before)
        self.assertEqual(self.store.unread(agent="Hector", topics=["t1"])["actionable_count"], hector_before)
        self.assertEqual(self.store.unread(agent="dasteam.monitor", topics=["t1"])["actionable_count"], mon_before)

        # Pressing OK / Dismiss twice in a row is idempotent (no Conflict, no duplicate withdrawal message).
        again_ok = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="ok")
        again_dismiss = self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="dismiss")
        again_withdraw = self.store.withdraw_owner_question(question_id=q["id"], by="Wolf", reason="late")
        self.assertEqual((again_ok["state"], again_ok["closed_by"], again_ok["reply_id"]),
                         ("withdrawn", "Wolf", res["reply_id"]))
        self.assertEqual((again_dismiss["state"], again_dismiss["closed_by"], again_dismiss["reply_id"]),
                         ("withdrawn", "Wolf", res["reply_id"]))
        self.assertEqual((again_withdraw["state"], again_withdraw["closed_by"], again_withdraw["reply_id"]),
                         ("withdrawn", "Wolf", res["reply_id"]))
        self.assertEqual(len(self.store.get_thread(q["id"])), 2)
        # Non-owner still refused even after close; asker re-withdraw still raises Conflict.
        with self.assertRaises(UsageError):
            self.store.answer_owner_question(question_id=q["id"], by="Priam", choice="OK")
        with self.assertRaises(Conflict):
            self.store.withdraw_owner_question(question_id=q["id"], by="dasteam.monitor", reason="dup")

        # Already withdrawn by monitor: owner clicking OK or legacy Dismiss is idempotent (no error, no duplicate mail).
        q_mon = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text="Prompt cleared", options=[])
        mon_w = self.store.withdraw_owner_question(question_id=q_mon["id"], by="dasteam.monitor", reason="pane prompt cleared")
        ok_after_mon = self.store.answer_owner_question(question_id=q_mon["id"], by="Wolf", choice="OK")
        dismiss_after_mon = self.store.answer_owner_question(question_id=q_mon["id"], by="Wolf", choice="Dismiss")
        self.assertEqual((ok_after_mon["state"], ok_after_mon["closed_by"], ok_after_mon["reply_id"]),
                         ("withdrawn", "dasteam.monitor", mon_w["reply_id"]))
        self.assertEqual((dismiss_after_mon["state"], dismiss_after_mon["closed_by"], dismiss_after_mon["reply_id"]),
                         ("withdrawn", "dasteam.monitor", mon_w["reply_id"]))
        self.assertEqual(len(self.store.get_thread(q_mon["id"])), 2)

        # Legacy choice="Dismiss" still closes an open optionless notice (already-open browser tabs).
        q_legacy = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text="Legacy tab", options=[])
        leg = self.store.answer_owner_question(question_id=q_legacy["id"], by="Wolf", choice="Dismiss")
        self.assertEqual((leg["state"], leg["closed_by"]), ("withdrawn", "Wolf"))

        # Owner can also withdraw an optionless question directly, while optioned questions still refuse owner withdraw
        # and still raise Conflict when answered after close (even if an option is named "OK").
        q2 = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text="Limit reached", options=[])
        w2 = self.store.withdraw_owner_question(question_id=q2["id"], by="Wolf", reason="handled")
        self.assertEqual((w2["state"], w2["closed_by"], w2["reason"]), ("withdrawn", "Wolf", "handled"))
        q_opts = self.store.ask_owner(topic="t1", sender="Hector", text="Approve?", options=["OK", "Cancel"])
        with self.assertRaises(UsageError):
            self.store.withdraw_owner_question(question_id=q_opts["id"], by="Wolf", reason="nope")
        self.store.answer_owner_question(question_id=q_opts["id"], by="Wolf", choice="OK")
        with self.assertRaises(Conflict):
            self.store.answer_owner_question(question_id=q_opts["id"], by="Wolf", choice="OK")

    def test_owner_questions_latest_and_filters_beyond_200(self) -> None:
        ids = []
        for i in range(210):
            q = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text=f"Notice {i}",
                                     options=[], subject=f"Notice #{i}")
            self.store.withdraw_owner_question(question_id=q["id"], by="Wolf", reason="dismissed")
            ids.append(q["id"])
        latest_all = self.store.owner_questions(state="withdrawn", asker="dasteam.monitor", latest=True, limit=5)
        self.assertEqual([x["id"] for x in latest_all], ids[-5:])
        by_subj = self.store.owner_questions(state="withdrawn", asker="dasteam.monitor",
                                             subjects=["Notice #209"], latest=True, limit=200)
        self.assertEqual([x["id"] for x in by_subj], [ids[-1]])

    def test_a_plain_message_is_no_question(self) -> None:
        m = self.store.send_message(topic="t1", sender="Hector", to=["Wolf"], kind="question", body="Ship it?")
        with self.assertRaises(NotFound):
            self.store.answer_owner_question(question_id=m["id"], by="Wolf", choice="yes")

    def test_discuss_closes_and_notifies_the_original_asker(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector.sub", text="Which approach?",
                                 options=["first", "second"])
        with self.assertRaises(UsageError):
            self.store.discuss_owner_question(question_id=q["id"], by="Priam")
        self.assertEqual(self.store.owner_questions()[0]["state"], "waiting_owner")
        result = self.store.discuss_owner_question(question_id=q["id"], by="Wolf")
        self.assertEqual((result["state"], result["choice"], result["closed_by"]), ("discuss", None, "Wolf"))
        self.assertEqual(self.store.owner_questions(), [])
        [message] = self.store.read_messages([result["reply_id"]])
        self.assertEqual((message["kind"], message["to"], message["reply_to"]),
                         ("question", ["Hector.sub"], q["id"]))
        self.assertIn(f"msg read {q['id']}", message["body"])
        self.assertIn(f"msg thread {q['id']}", message["body"])
        self.assertIn('["first", "second"]', message["body"])
        with self.assertRaises(Conflict):
            self.store.discuss_owner_question(question_id=q["id"], by="Wolf")
        with self.assertRaises(Conflict):
            self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="first")

    def test_discuss_routes_one_recipient_for_departed_askers(self) -> None:
        for asker, session, done, expected in (
            ("Hector", None, None, "Hector"),
            ("Hector", "h", None, "Hector"),
            ("Hector.sub", "hs", "[DONE] finished", "Hector"),
            ("Hector", "h2", "[DONE] finished", "Priam"),
        ):
            with self.subTest(asker=asker, done=done):
                q = self.store.ask_owner(topic="t1", sender=asker, text="Which approach?")
                if session:
                    self.store.leave_session(session_id=session, done_status=done)
                result = self.store.discuss_owner_question(question_id=q["id"], by="Wolf", text="Please consider B")
                [message] = self.store.read_messages([result["reply_id"]])
                self.assertEqual(message["to"], [expected])
                self.assertIn("Please consider B", message["body"])
                self.assertIn(asker, message["body"])
                if session == "h" and done is None:
                    self.store.join_session(session_id="h2", agent="Hector", topics=["t1"])
                elif session == "h2":
                    break

    def test_discuss_long_note_keeps_instructions_and_offloads_full_text(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Which?")
        result = self.store.discuss_owner_question(question_id=q["id"], by="Wolf", text="z" * 10000)
        [message] = self.store.read_messages([result["reply_id"]])
        self.assertIn("interactive discussion dialog", message["body"])
        self.assertIn("full text saved to artifact", message["body"])
        self.assertIn("z" * 10000, Path(message["artifacts"][0]["resolved_path"]).read_text())

    def test_over_the_daemon(self) -> None:
        srv, _ = start_daemon(self.cfg, host="127.0.0.1", port=0)
        threading.Thread(target=srv.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True).start()
        try:
            remote = RemoteStore(self.cfg, f"http://127.0.0.1:{srv.server_address[1]}")
            q = remote.ask_owner(topic="t1", sender="Hector", text="Ship it?")
            self.assertEqual([x["id"] for x in remote.owner_questions(to="Wolf")], [q["id"]])
            self.assertEqual(remote.answer_owner_question(question_id=q["id"], by="Wolf", choice="no")["state"], "answered")
            with self.assertRaises(Conflict):
                remote.answer_owner_question(question_id=q["id"], by="Wolf", choice="yes")
            with self.assertRaises(NotFound):
                remote.withdraw_owner_question(question_id=q["id"] + 1000, by="Hector", reason="x")
            other = remote.ask_owner(topic="t1", sender="Hector", text="Discuss this?")
            self.assertEqual(remote.discuss_owner_question(question_id=other["id"], by="Wolf")["state"], "discuss")
        finally:
            srv.shutdown()
            srv.server_close()

class TestAskOwnerCli(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = _home(Path(self.tmp.name))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t1")
        self.store.create_topic("t2")
        self.store.join_session(session_id="h", agent="Hector", topics=["t1"])
        self.store.join_session(session_id="o", agent="Other", topics=["t2"])

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def cli(self, *args: str, who: str = "Hector", topic: str = "t1") -> tuple[int, str, str]:
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            try:
                rc = msg_cli(["--home", str(self.home), "--as", who, "--topic", topic, *args])
            except SystemExit as e:  # refused by the argument parser
                rc = int(e.code)
        return rc, out.getvalue(), err.getvalue()

    def test_ask_list_and_withdraw(self) -> None:
        task = self.store.add_task(topic="t1", title="land it", owner="Hector", assigner="Hector")
        rc, out, err = self.cli("ask-owner", "Ship the change?", "--task", str(task["id"]))
        self.assertEqual(rc, 0, err)
        [q] = self.store.owner_questions()
        self.assertEqual((q["text"], q["options"], q["task_id"]), ("Ship the change?", ["yes", "no"], task["id"]))
        self.assertEqual(out.strip(), f"question #{q['id']} -> Wolf [yes|no]")
        rc, out, err = self.cli("ask-owner", "Which approach?", "--options", "A,B,neither")
        self.assertEqual(rc, 0, err)
        second = self.store.owner_questions()[1]
        self.assertEqual(second["options"], ["A", "B", "neither"])
        self.cli("ask-owner", "Elsewhere?", who="Other", topic="t2")
        rc, out, err = self.cli("ask-owner", "--list")
        self.assertEqual(rc, 0, err)
        lines = out.strip().splitlines()
        self.assertEqual(len(lines), 2)  # the caller's team only
        self.assertTrue(lines[0].startswith(f"#{q['id']} ") and "Hector" in lines[0] and "Ship the change?" in lines[0])
        self.assertIn(f"task #{task['id']}", lines[0])
        rc, out, err = self.cli("--json", "ask-owner", "--list")
        self.assertEqual([x["id"] for x in json.loads(out)], [q["id"], second["id"]])
        self.assertIn("waiting on Wolf", lines[0])
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Which release?")
        rc, out, err = self.cli("ask-owner", "--list")
        self.assertIn("waiting on Hector", out.splitlines()[0])
        rc, out, err = self.cli("ask-owner", "--reply", str(q["id"]), "The", "next", "one.")
        self.assertEqual(rc, 0, err)
        self.assertEqual(out.strip(), f"question #{q['id']}: reply sent, waiting on Wolf")
        self.assertEqual(self.store.owner_questions()[0]["thread"][-1]["text"], "The next one.")
        rc, _, err = self.cli("ask-owner", "--reply", str(q["id"]), "mine", who="Other", topic="t2")
        self.assertEqual(rc, EX_USAGE)
        rc, out, err = self.cli("ask-owner", "--withdraw", str(q["id"]), "answered", "in", "chat")
        self.assertEqual(rc, 0, err)
        self.assertEqual(out.strip(), f"question #{q['id']} withdrawn")
        self.assertEqual(self.store.owner_questions(state="all")[0]["reason"], "answered in chat")
        rc, _, err = self.cli("ask-owner", "--withdraw", str(q["id"]), "again")
        self.assertEqual(rc, EX_USAGE)
        self.assertIn("withdrawn", err)

    def test_usage(self) -> None:
        for args in (("ask-owner",), ("ask-owner", "--withdraw", "1"), ("ask-owner", "--list", "extra"),
                     ("ask-owner", "--list", "--withdraw", "1", "x"), ("ask-owner", "--list", "--options", "a,b"),
                     ("ask-owner", "--list", "--file", "/tmp/x.md"),
                     ("ask-owner", "--reply", "1"), ("ask-owner", "--reply", "1", "--withdraw", "1", "x"),
                     ("ask-owner", "--reply", "1", "x", "--task", "2"),
                     ("ask-owner", "--withdraw", "1", "--file", "/tmp/x.md"),
                     ("ask-owner", "--file", "/tmp/x.md", "extra"),
                     ("ask-owner", "--file", "/nonexistent/ask-owner-missing-7297.md")):
            with self.subTest(args=args):
                with mock.patch("sys.stdin", io.StringIO("")):
                    rc, _, err = self.cli(*args)
                self.assertEqual(rc, EX_USAGE, err)
                self.assertEqual(len(err.strip().splitlines()), 1)
        self.assertEqual(self.store.owner_questions(state="all"), [])

    def _clean_env(self) -> dict[str, str]:
        env = without_agent_identity(os.environ)
        for key in ("DASTEAM_URL", "DASTEAM_TOKEN", "DASTEAM_TOPIC", "PYTHONPATH"):
            env.pop(key, None)
        env["DASTEAM_HOME"] = str(self.home)
        return env

    def _run_bin(self, *args: str, stdin_text: str | None = None, stdin_fh=None) -> subprocess.CompletedProcess[str]:
        cmd = [sys.executable, str(BIN_MSG), "--home", str(self.home), "--as", "Hector", "--topic", "t1", *args]
        kw: dict = dict(capture_output=True, text=True, env=self._clean_env(), timeout=10.0)
        if stdin_fh is not None:
            kw["stdin"] = stdin_fh
        elif stdin_text is not None:
            kw["input"] = stdin_text
        else:
            kw["stdin"] = subprocess.DEVNULL
        return subprocess.run(cmd, **kw)

    def test_multiline_newlines_file_and_stdin(self) -> None:
        body = "**Decision:** Cut release `v2.1` today?\n\n- CI green on all shards\n- Docs updated\n\nDefault: **yes**"
        # 1. Positional multi-line argument preserves newlines.
        rc, out, err = self.cli("ask-owner", body, "--options", "yes,defer")
        self.assertEqual(rc, 0, err)
        q1 = self.store.owner_questions()[0]
        self.assertEqual(q1["text"], body)

        # 2. --file PATH reads multi-line UTF-8 markdown and normalizes CRLF.
        q_file = Path(self.tmp.name) / "question.md"
        q_file.write_bytes(body.replace("\n", "\r\n").encode("utf-8"))
        rc, out, err = self.cli("ask-owner", "--file", str(q_file), "--options", "yes,defer")
        self.assertEqual(rc, 0, err)
        q2 = self.store.owner_questions()[1]
        self.assertEqual(q2["text"], body)

        # 3. Piped stdin (implicit and explicit `-`) and redirected file via bin/msg preserve newlines.
        res_pipe = self._run_bin("ask-owner", "--options", "a,b", stdin_text=body + "\n")
        self.assertEqual(res_pipe.returncode, 0, res_pipe.stderr)
        q3 = self.store.owner_questions()[2]
        self.assertEqual(q3["text"], body)

        res_dash = self._run_bin("ask-owner", "-", "--options", "a,b", stdin_text=body + "\n")
        self.assertEqual(res_dash.returncode, 0, res_dash.stderr)
        q4 = self.store.owner_questions()[3]
        self.assertEqual(q4["text"], body)

        with q_file.open("r", encoding="utf-8") as fh:
            res_redir = self._run_bin("ask-owner", "--options", "a,b", stdin_fh=fh)
        self.assertEqual(res_redir.returncode, 0, res_redir.stderr)
        q5 = self.store.owner_questions()[4]
        self.assertEqual(q5["text"], body)

        # 4. --reply supports --file, explicit `-`, and piped stdin while preserving newlines.
        self.store.follow_up_owner_question(question_id=q1["id"], by="Wolf", text="Which branch?")
        rep_body = "Details:\n\n- Branch: `release/2.1`\n- Commit: `abc1234`"
        rep_file = Path(self.tmp.name) / "reply.md"
        rep_file.write_text(rep_body, encoding="utf-8")
        rc, _, err = self.cli("ask-owner", "--reply", str(q1["id"]), "--file", str(rep_file))
        self.assertEqual(rc, 0, err)
        self.assertEqual(self.store.owner_questions()[0]["thread"][-1]["text"], rep_body)

        res_rep_pipe = self._run_bin("ask-owner", "--reply", str(q1["id"]), stdin_text=rep_body + "\n")
        self.assertEqual(res_rep_pipe.returncode, 0, res_rep_pipe.stderr)
        self.assertEqual(self.store.owner_questions()[0]["thread"][-1]["text"], rep_body)

        res_rep_dash = self._run_bin("ask-owner", "--reply", str(q1["id"]), "--file", "-", stdin_text=rep_body + "\n")
        self.assertEqual(res_rep_dash.returncode, 0, res_rep_dash.stderr)
        self.assertEqual(self.store.owner_questions()[0]["thread"][-1]["text"], rep_body)

    def test_cli_long_paragraph_refusal_ask_and_reply(self) -> None:
        wall = "This is a long unbroken paragraph explaining everything at once without any structure. " * 6
        self.assertGreater(len(wall), MAX_PARAGRAPH_CHARS)

        # ask-owner positional and --file both refuse with EX_USAGE=64 and 1-line hint naming 400.
        rc, _, err = self.cli("ask-owner", wall)
        self.assertEqual(rc, EX_USAGE)
        self.assertEqual(len(err.strip().splitlines()), 1)
        self.assertIn("400", err)

        bad_file = Path(self.tmp.name) / "wall.md"
        bad_file.write_text(wall, encoding="utf-8")
        rc, _, err = self.cli("ask-owner", "--file", str(bad_file))
        self.assertEqual(rc, EX_USAGE)
        self.assertEqual(len(err.strip().splitlines()), 1)
        self.assertIn("400", err)

        # Piped stdin refusal via bin/msg.
        res_pipe = self._run_bin("ask-owner", stdin_text=wall)
        self.assertEqual(res_pipe.returncode, EX_USAGE)
        self.assertEqual(len(res_pipe.stderr.strip().splitlines()), 1)
        self.assertIn("400", res_pipe.stderr)

        # Short question succeeds, then --reply refuses >400-char paragraph via positional, --file, and stdin.
        rc, _, err = self.cli("ask-owner", "Short decision?")
        self.assertEqual(rc, 0, err)
        [q] = self.store.owner_questions()
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Why?")

        for rep_args in (
            ("ask-owner", "--reply", str(q["id"]), wall),
            ("ask-owner", "--reply", str(q["id"]), "--file", str(bad_file)),
        ):
            with self.subTest(rep_args=rep_args):
                rc, _, err = self.cli(*rep_args)
                self.assertEqual(rc, EX_USAGE)
                self.assertEqual(len(err.strip().splitlines()), 1)
                self.assertIn("400", err)

        res_rep_pipe = self._run_bin("ask-owner", "--reply", str(q["id"]), stdin_text=wall)
        self.assertEqual(res_rep_pipe.returncode, EX_USAGE)
        self.assertEqual(len(res_rep_pipe.stderr.strip().splitlines()), 1)
        self.assertIn("400", res_rep_pipe.stderr)


class TestOwnerQuestionsOnThePage(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = _home(Path(self.tmp.name))
        self.cfg = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("t1")
        self.store.join_session(session_id="h", agent="Hector", topics=["t1"])
        self.dash = Dashboard(self.store, self.cfg, interval_s=0.25)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dash, LOCAL_HOSTS))
        self.server.daemon_threads = True
        self.port = self.server.server_address[1]
        self.serving = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True)
        self.serving.start()
        self.dash.start()

    def tearDown(self) -> None:
        self.dash.close()  # waits for the refresh in progress, which reads the home
        self.server.shutdown()
        self.server.server_close()
        self.serving.join()
        self.store.close()
        self.tmp.cleanup()

    def snapshot(self) -> dict:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            conn.request("GET", "/api/snapshot", headers={"Host": f"localhost:{self.port}"})
            return json.loads(conn.getresponse().read())
        finally:
            conn.close()

    def post(self, body: object, token: str | None, origin: str | None = None,
             path: str = "/api/questions/answer") -> tuple[int, dict]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        headers = {"Host": f"localhost:{self.port}", "Content-Type": "application/json"}
        if token is not None:
            headers["X-Dasteam-Token"] = token
        if origin is not None:
            headers["Origin"] = origin
        try:
            conn.request("POST", path, body=json.dumps(body), headers=headers)
            r = conn.getresponse()
            return r.status, json.loads(r.read() or b"{}")
        finally:
            conn.close()

    def wait_for(self, pred) -> dict:
        deadline = time.monotonic() + 10.0
        version = self.dash.version
        while True:
            snap = self.snapshot()
            if pred(snap):
                return snap
            self.assertLess(time.monotonic(), deadline, "the page never showed it")
            version, _ = self.dash.next_payload(version, 5.0)

    def test_section_and_answer(self) -> None:
        self.dash.next_payload(0, 5.0)
        self.assertEqual(self.snapshot()["questions"], [])
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?\nDetails.")
        snap = self.wait_for(lambda s: s["questions"])
        [shown] = snap["questions"]
        self.assertEqual((shown["id"], shown["asker"], shown["topic"], shown["text"], shown["options"]),
                         (q["id"], "Hector", "t1", "Ship it?\nDetails.", ["yes", "no"]))
        token, path_ok = snap["token"], f"http://localhost:{self.port}"
        self.assertEqual(self.post({"id": q["id"], "choice": "yes"}, None)[0], 403)
        self.assertEqual(self.post({"id": q["id"], "choice": "yes"}, token, origin="https://evil.example")[0], 403)
        self.assertEqual(self.post({"id": q["id"], "choice": "yes"}, "stale")[0], 403)
        for invalid in (True, -1, str(q["id"]), 2**63, None):
            with self.subTest(id=invalid):
                self.assertEqual(self.post({"id": invalid, "choice": "yes"}, token)[0], 400)
        self.assertEqual(self.post([q["id"]], token)[0], 400)
        self.assertEqual(self.post({"id": q["id"] + 1000, "choice": "yes"}, token)[0], 404)
        self.assertEqual(self.post({"id": q["id"], "choice": "maybe"}, token)[0], 400)
        self.assertEqual(self.post({"id": q["id"], "text": "x" * (SEND_MAX + 1)}, token)[0], 400)
        self.assertEqual(self.post({"id": q["id"]}, token)[0], 400)  # no answer
        self.assertEqual(self.post({"id": q["id"], "text": "  "}, token)[0], 400)
        self.assertEqual(self.store.owner_questions()[0]["state"], "waiting_owner")
        # Text alone: a follow-up to the asker; the question stays open, waiting on the agent.
        status, res = self.post({"id": q["id"], "text": "Which release?"}, token, origin=path_ok)
        self.assertEqual((status, res["state"], res["choice"]), (200, "waiting_agent", None))
        [m] = self.store.read_messages([res["sent"]])
        self.assertEqual((m["kind"], m["to"], m["reply_to"]), ("question", ["Hector"], q["id"]))
        snap = self.wait_for(lambda s: s["questions"] and s["questions"][0]["state"] == "waiting_agent")
        self.assertEqual([(e["author"], e["text"]) for e in snap["questions"][0]["thread"]], [("owner", "Which release?")])
        self.store.reply_owner_question(question_id=q["id"], by="Hector", text="The next one.")
        snap = self.wait_for(lambda s: s["questions"] and s["questions"][0]["state"] == "waiting_owner")
        self.assertEqual([e["author"] for e in snap["questions"][0]["thread"]], ["owner", "agent"])
        # Yes/No with text: answers and closes; the text is in the decision mail.
        status, res = self.post({"id": q["id"], "choice": "no", "text": "not this week"}, token, origin=path_ok)
        self.assertEqual((status, res["state"], res["choice"]), (200, "answered", "no"))
        [reply] = self.store.read_messages([res["reply_id"]])
        self.assertEqual((reply["kind"], reply["sender_disp"], reply["to"], reply["reply_to"], reply["body"]),
                         ("decision", "Wolf", ["Hector"], q["id"], "no\n\nnot this week"))
        self.assertEqual(self.post({"id": q["id"], "text": "and?"}, token)[0], 409)
        self.assertEqual(self.post({"id": q["id"], "choice": "yes"}, token)[0], 409)
        self.wait_for(lambda s: not s["questions"])
        withdrawn = self.store.ask_owner(topic="t1", sender="Hector", text="Other?")
        self.store.withdraw_owner_question(question_id=withdrawn["id"], by="Hector", reason="answered in chat")
        self.assertEqual(self.post({"id": withdrawn["id"], "choice": "yes"}, token)[0], 409)

    def test_discuss_from_page_closes_and_wakes_asker(self) -> None:
        self.dash.next_payload(0, 5.0)
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Discuss the release?",
                                 options=["today", "tomorrow"])
        snap = self.wait_for(lambda s: s["questions"])
        token = snap["token"]
        path = "/api/questions/discuss"
        self.assertEqual(self.post({"id": q["id"]}, None, path=path)[0], 403)
        self.assertEqual(self.post({"id": True}, token, path=path)[0], 400)
        self.assertEqual(self.post({"id": q["id"], "text": 123}, token, path=path)[0], 400)
        self.assertEqual(self.post({"id": q["id"], "text": "x" * (SEND_MAX + 1)}, token, path=path)[0], 400)
        self.assertEqual(self.store.owner_questions()[0]["state"], "waiting_owner")
        status, result = self.post({"id": q["id"], "text": "Please consider tomorrow"}, token, path=path)
        self.assertEqual((status, result["state"]), (200, "discuss"))
        [message] = self.store.read_messages([result["reply_id"]])
        self.assertEqual((message["kind"], message["to"]), ("question", ["Hector"]))
        self.assertIn("interactive discussion dialog", message["body"])
        self.assertIn("Please consider tomorrow", message["body"])
        unread = self.store.unread(agent="Hector", topics=["t1"], session_id="h")
        self.assertIn(message["id"], [m["id"] for m in unread["messages"]])
        self.wait_for(lambda s: not s["questions"])
        self.assertEqual(self.post({"id": q["id"]}, token, path=path)[0], 409)

    def test_optionless_question_dismiss_from_page(self) -> None:
        self.dash.next_payload(0, 5.0)
        q = self.store.ask_owner(topic="t1", sender="dasteam.monitor",
                                 text="Hector waiting at a permission prompt", options=[],
                                 subject="Hector (claude, host dev3) waiting at a permission prompt since 17:05 PST")
        snap = self.wait_for(lambda s: s["questions"])
        [shown] = snap["questions"]
        self.assertEqual((shown["id"], shown["options"]), (q["id"], []))
        token = snap["token"]
        # Non-dismiss answer, follow-up, and discuss are rejected.
        self.assertEqual(self.post({"id": q["id"], "choice": "yes"}, token)[0], 400)
        self.assertEqual(self.post({"id": q["id"], "text": "follow up"}, token)[0], 400)
        self.assertEqual(self.post({"id": q["id"]}, token, path="/api/questions/discuss")[0], 400)
        # OK closes the question as withdrawn without waking agents and clears the snapshot.
        hector_before = self.store.unread(agent="Hector", topics=["t1"])["actionable_count"]
        status, res = self.post({"id": q["id"], "choice": "OK", "text": ""}, token)
        self.assertEqual((status, res["state"], res["choice"]), (200, "withdrawn", None))
        self.assertEqual(self.store.unread(agent="Hector", topics=["t1"])["actionable_count"], hector_before)
        self.wait_for(lambda s: not s["questions"])
        # Repeat OK and legacy Dismiss are idempotent HTTP 200 with zero duplicate messages.
        thread_len = len(self.store.get_thread(q["id"]))
        self.assertEqual(self.post({"id": q["id"], "choice": "OK"}, token)[0], 200)
        self.assertEqual(self.post({"id": q["id"], "choice": "Dismiss"}, token)[0], 200)
        self.assertEqual(len(self.store.get_thread(q["id"])), thread_len)

        # Monitor-withdrawn optionless notice: late OK and legacy Dismiss return HTTP 200 cleanly.
        q_mon = self.store.ask_owner(topic="t1", sender="dasteam.monitor", text="Cleared", options=[])
        self.store.withdraw_owner_question(question_id=q_mon["id"], by="dasteam.monitor", reason="pane prompt cleared")
        mon_thread_len = len(self.store.get_thread(q_mon["id"]))
        st_ok, body_ok = self.post({"id": q_mon["id"], "choice": "OK"}, token)
        st_dis, body_dis = self.post({"id": q_mon["id"], "choice": "Dismiss"}, token)
        self.assertEqual((st_ok, body_ok["state"]), (200, "withdrawn"))
        self.assertEqual((st_dis, body_dis["state"]), (200, "withdrawn"))
        self.assertEqual(len(self.store.get_thread(q_mon["id"])), mon_thread_len)

        # Optioned decision question with an "OK" option STILL returns 409 once closed.
        q_dec = self.store.ask_owner(topic="t1", sender="Hector", text="Proceed?", options=["OK", "Cancel"])
        self.assertEqual(self.post({"id": q_dec["id"], "choice": "OK"}, token)[0], 200)
        self.assertEqual(self.post({"id": q_dec["id"], "choice": "OK"}, token)[0], 409)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_question_mail_is_not_unread_mail(self) -> None:
        # The owner's case (12-15): the page is open, an agent asks him, he answers on the page; the
        # question and its exchange are in his mail, but the mail badge does not count them (the
        # Questions badge tracks them). A plain message from the agent still counts.
        self.dash.next_payload(0, 5.0)
        before = self.snapshot()
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
        self.store.follow_up_owner_question(question_id=q["id"], by="Wolf", text="Which release?")
        self.store.reply_owner_question(question_id=q["id"], by="Hector", text="The next one.")
        self.store.answer_owner_question(question_id=q["id"], by="Wolf", choice="yes")
        gone = self.store.ask_owner(topic="t1", sender="Hector", text="Other?")
        self.store.withdraw_owner_question(question_id=gone["id"], by="Hector", reason="answered in chat")
        self.store.ask_owner(topic="t1", sender="Hector", text="Still open?")
        plain = self.store.send_message(topic="t1", sender="Hector", to=["Wolf"], kind="fyi", subject="done", body="merged")
        after = self.wait_for(lambda s: any(m["id"] == plain["id"] for m in s["mail"]["messages"]))
        # The mail panel still lists them all: three questions, the reply, the withdrawal, the message.
        incoming = [m["kind"] for m in after["mail"]["messages"] if m["sender_disp"] != "Wolf"]
        self.assertEqual(incoming, ["owner_question", "reply", "owner_question", "withdrawn", "owner_question", "fyi"])
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const page = fs.readFileSync(process.argv[1], "utf8");
const [before, after] = [JSON.parse(process.argv[2]), JSON.parse(process.argv[3])];
const byId = { mailbtn: { hidden: true, classList: { toggle() {} } }, mail: { hidden: true }, mailbadge: { textContent: "" } };
const document = { getElementById: id => byId[id] };
const store = new Map();
const localStorage = { getItem: k => store.get(k) ?? null, setItem: (k, v) => store.set(k, String(v)) };
const mail = { open: false, seen: null };
const setText = (id, t) => { byId[id].textContent = t; };
eval(page.slice(page.indexOf("const incoming = "), page.indexOf("function setReply(")) +
     page.match(/^function renderMail\(.*?^}/ms)[0] + "\nglobalThis.renderMail = renderMail;");
renderMail(before);  // the page open before the question came
assert.equal(byId.mailbadge.textContent, "");
renderMail(after);
assert.equal(byId.mailbadge.textContent, "1");  // the plain message only
"""
        page = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
        subprocess.run(["node", "-e", script, str(page), json.dumps(before), json.dumps(after)], check=True)

    def test_answering_needs_an_owner_name(self) -> None:
        q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
        self.dash.ui["as"] = None
        self.dash.next_payload(0, 5.0)
        status, err = self.post({"id": q["id"], "choice": "yes"}, self.snapshot()["token"])
        self.assertEqual(status, 400)
        self.assertIn("[web] as", err["error"])

    def test_event_stream_carries_the_section_when_it_changes(self) -> None:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        try:
            conn.request("GET", "/api/events", headers={"Host": "127.0.0.1"})
            r = conn.getresponse()

            def event() -> dict:
                while True:
                    line = r.fp.readline()
                    if line.startswith(b"data: "):
                        return json.loads(line[6:])

            first = event()
            self.assertEqual(first["questions"], [])  # the whole snapshot first
            self.assertNotIn("questions", event())  # unchanged: not sent again
            q = self.store.ask_owner(topic="t1", sender="Hector", text="Ship it?")
            deadline = time.monotonic() + 10.0
            while True:
                ev = event()
                if "questions" in ev:
                    break
                self.assertLess(time.monotonic(), deadline)
            self.assertEqual([x["id"] for x in ev["questions"]], [q["id"]])
        finally:
            conn.close()

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_discuss_sends_draft_and_keeps_it_on_failure(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const quest = {state: new Map(), drafts: new Map([[7, "A note"]])};
const snap = {token: "token"}, memo = {};
const render = () => {};
let sent, ok = false;
const fetch = async (_, req) => { sent = JSON.parse(req.body); return {ok, status: 500, json: async () => ({})}; };
eval(page.match(/^async function discussQuestion\(.*?^}/ms)[0] + "\nglobalThis.discussQuestion = discussQuestion;");
(async () => {
  await discussQuestion(7);
  assert.deepEqual(sent, {id: 7, text: "A note"});
  assert.equal(quest.drafts.get(7), "A note");
  ok = true;
  await discussQuestion(7);
  assert.equal(quest.drafts.has(7), false);
  assert.equal(quest.state.get(7).done, true);
})().catch(e => { console.error(e); process.exitCode = 1; });
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_page_groups_and_card(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const fn = name => eval(page.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0] + "\n" + name);
const groups = fn("questionGroups"), fresh = fn("questionsNew"), questionKey = fn("questionKey");
const q = (id, asker, created_at, topic = "t1", state = "waiting_owner", thread = []) =>
  ({id, asker, created_at, topic, state, thread});
// By agent, the agent with the oldest question first; each agent's questions oldest first.
const g = groups([q(3, "Zed", 30), q(1, "Ann", 20), q(2, "Zed", 10), q(4, "Ann", 5, "t2")]);
assert.deepEqual(g.map(x => [x.asker, x.questions.map(y => y.id)]), [["Ann", [4, 1]], ["Zed", [2, 3]]]);
assert.deepEqual(g[0].teams, ["t1", "t2"]);
// New: waiting on the owner in a form the page has not shown: a new question, or one the agent
// replied to (back to waiting on the owner).
const k1 = questionKey(q(1, "A", 1));
assert.deepEqual(fresh([q(1, "A", 1)], new Set()), [1]);
assert.deepEqual(fresh([q(1, "A", 1)], new Set([k1])), []);
assert.deepEqual(fresh([q(1, "A", 1), q(2, "B", 2)], new Set([k1])), [2]);
assert.deepEqual(fresh([], new Set()), []);
const asked = q(1, "A", 1, "t1", "waiting_agent", [{id: 5, author: "owner"}]);
assert.deepEqual(fresh([asked], new Set([k1])), []);  // waiting on the agent: not told
assert.deepEqual(fresh([asked], new Set()), []);
const replied = q(1, "A", 1, "t1", "waiting_owner", [{id: 5, author: "owner"}, {id: 6, author: "agent"}]);
assert.deepEqual(fresh([replied], new Set([k1, questionKey(asked)])), [1]);  // told again
assert.notEqual(questionKey(replied), k1);
// A question's card: its text, task link and age, one button per option, a text field and Submit.
const el = (tag, attrs, ...kids) => ({tag, attrs: attrs || {}, kids: kids.flat(Infinity).filter(k => k != null)});
const md = text => [text], age = s => `${s}s`, taskCard = t => t, memo = {}, render = () => {};
const quest = {drafts: new Map([[7, "draft"]]), choice: new Map([[7, "no"]]), state: new Map()};
const card = eval(page.match(/^function questionCard\(.*?^}/ms)[0] + "\nquestionCard")(
  {id: 7, topic: "t1", task_id: 3, created_at: 100, time: "10:00", text: "Ship it?", options: ["yes", "no"],
   asker: "Hector", state: "waiting_agent", thread: [{id: 8, author: "owner", who: "Wolf", text: "Which release?", created_at: 120},
                                                     {id: 9, author: "agent", who: "Hector", text: "The next one.", created_at: 150}]},
  {t: 160, tasks: [{id: 3, title: "land"}]});
const all = n => [n, ...(n.kids || []).flatMap(k => typeof k === "object" ? all(k) : [])];
const nodes = all(card), texts = nodes.map(n => n.attrs && n.attrs.text);
// One button per option (answers and closes, with the text), the text field and a follow-up button.
assert.deepEqual(nodes.filter(n => n.attrs.class === "qopt").map(n => n.attrs.text), ["yes", "no", "Discuss"]);
assert.ok(texts.includes("Send follow-up") && texts.includes("task #3") && texts.includes("60s") && texts.includes("#7"));
assert.ok(texts.includes("waiting on Hector"));
// The exchange as a short thread, oldest first, after the question.
const entries = nodes.filter(n => n.attrs.class && n.attrs.class.startsWith("qentry"));
assert.deepEqual(entries.map(n => [n.attrs.class, all(n).flatMap(x => x.kids || []).filter(k => typeof k === "string")]),
                 [["qentry owner", ["Which release?"]], ["qentry agent", ["The next one."]]]);
assert.equal(nodes.find(n => n.tag === "textarea").value, "draft");
assert.ok(nodes.find(n => n.attrs.class === "qbody md").kids.includes("Ship it?"));
for (const id of ["qbtn", "qbadge"]) assert.ok(page.includes(`id="${id}"`), id);
for (const gone of ["qmodal", "sec-questions"]) assert.ok(!page.includes(gone), gone);  // no popup, no panel
// Mail and Questions are one set of elements (ids unique in the page), served in the page's row of
// controls before the team selector: mail, then questions, then the teamselect; that row is in the header.
const ids = [...page.matchAll(/\bid="([^"]+)"/g)].map(m => m[1]);
assert.deepEqual(ids.filter((id, i) => ids.indexOf(id) !== i), []);
const second = page.match(/<div class="filters" id="filters">[\s\S]*?id="appearance-btn"/)[0];
const at = id => second.indexOf(`id="${id}"`);
assert.ok(at("pageactions") > 0 && at("pageactions") < at("mailbtn") && at("mailbtn") < at("qbtn") && at("qbtn") < at("teamselect"), second);
const header = page.match(/<header>[\s\S]*?<\/header>/)[0];
assert.ok(header.includes(second));
// The page moves them by the narrow-layout query, the same query as the mobile stylesheet, which
// hides that row (it is the Filter sheet there): phones get them in the header's actions,
// after Filter; wider screens keep them before the team selector.
const query = page.match(/const narrowQuery = .*?matchMedia\("([^"]+)"\)/)[1];
const mobile = page.slice(page.indexOf("@media " + query + " {"));
assert.ok(page.includes("@media " + query + " {") && /\n  \.filters \{ display: none; \}/.test(mobile.slice(0, mobile.indexOf("\n}\n"))));
const calls = [];
const box = {id: "pageactions"};
const document = {
  getElementById: id => id === "pageactions" ? box : {id, before: x => calls.push(["before", id, x.id])},
  querySelector: sel => ({sel, append: x => calls.push(["append", sel, x.id])}),
};
const place = eval(page.match(/^function placePageActions\(.*?^}/ms)[0] + "\nplacePageActions");
place(true); place(false);
assert.deepEqual(calls, [["append", "header .hactions", "pageactions"], ["before", "teamselect", "pageactions"]]);
assert.ok(/placePageActions\(narrowLayout\(\)\)/.test(page) && /addEventListener\("change", \(\) => placePageActions\(narrowLayout\(\)\)\)/.test(page));
assert.ok(page.includes('fetch("api/questions/answer"'));
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_question_markdown_safe_renderer_no_raw_html_no_remote_images(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs"), path = require("node:path");
const page = fs.readFileSync(process.argv[1], "utf8");
const stat = path.join(path.dirname(process.argv[1]), "static");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));
const markdownit = require(path.join(stat, "markdown-it.js"));
eval(
  pick(/^const FILE_MACHINE_RE = .*$/m) + "\n"
  + fn("parseFileRef") + "\n"
  + fn("formatFileHash") + "\n"
  + pick(/^const Q_PURIFY_OPTS = \{[\s\S]*?^\};/m) + "\n"
  + pick(/^const Q_FILE_REF_RE = .*$/m) + "\n"
  + fn("mdQuestionMark") + "\n"
  + fn("createQuestionMarkdown") + "\n"
  + fn("questionMarkdownHtml") + "\n"
  + "\nglobalThis.Q = { Q_PURIFY_OPTS, createQuestionMarkdown, questionMarkdownHtml };"
);

// Defense-in-depth DOMPurify forbid lists must block images, media, scripts, and remote src attrs.
for (const tag of ["img", "picture", "source", "video", "audio", "iframe", "svg", "style", "link", "script"]) {
  assert.ok(Q.Q_PURIFY_OPTS.FORBID_TAGS.includes(tag), "missing FORBID_TAGS: " + tag);
}
for (const attr of ["src", "srcset", "style"]) {
  assert.ok(Q.Q_PURIFY_OPTS.FORBID_ATTR.includes(attr), "missing FORBID_ATTR: " + attr);
}

const qmd = Q.createQuestionMarkdown(markdownit, null);

// 1. Raw HTML is escaped as literal text, never rendered as HTML tags.
const rawInput = '<script>alert(1)</script> <b>bold</b> <img src="https://evil.example/a.png" onerror="alert(1)"> <svg onload="alert(1)"></svg>';
const rawOut = qmd.render(rawInput);
assert.ok(!/<script\b/i.test(rawOut), rawOut);
assert.ok(!/<b\b/i.test(rawOut), rawOut);
assert.ok(!/<img\b/i.test(rawOut), rawOut);
assert.ok(!/<svg\b/i.test(rawOut), rawOut);
assert.ok(rawOut.includes("&lt;script&gt;"), rawOut);
assert.ok(rawOut.includes("&lt;b&gt;"), rawOut);

// 2. Markdown remote images MUST produce zero <img> tags (no remote fetch); links stay links.
const imgInput = "See ![diagram](https://example.com/x.png) and [![badge](https://example.com/b.png)](https://example.com/docs)";
const imgOut = qmd.render(imgInput);
assert.ok(!/<img\b/i.test(imgOut), imgOut);
assert.ok(imgOut.includes('href="https://example.com/x.png"'), imgOut);
assert.ok(imgOut.includes('href="https://example.com/docs"'), imgOut);

// 3. Structured markdown (decision, bullets, bold, code, options context, file ref, reply) renders cleanly.
const structured = [
  "**Decision:** Enable strict mode for `foo`?",
  "",
  "- Context: catches regressions (see allegro:/tmp/report.md#L12).",
  "- Options:",
  "  - **strict**: fail fast now.",
  "  - **soft**: warn only.",
  "",
  "Default: **strict**.",
].join("\n");
const okOut = qmd.render(structured);
assert.ok(okOut.includes("<strong>Decision:</strong>"), okOut);
assert.ok(okOut.includes("<code>foo</code>"), okOut);
assert.ok(okOut.includes("<ul>") && okOut.includes("<li>"), okOut);
assert.ok(okOut.includes('class="flink"') && okOut.includes("#file=allegro:/tmp/report.md#L12"), okOut);

// 4. questionMarkdownHtml passes Q_PURIFY_OPTS through DOMPurify.sanitize, and questionCard routes
// both question body and thread replies through renderQuestionMarkdown.
let seenOpts = null;
const fakePurify = { sanitize: (html, opts) => { seenOpts = opts; return html; } };
const sanitized = Q.questionMarkdownHtml(qmd, fakePurify, structured);
assert.equal(sanitized, okOut);
assert.deepEqual(seenOpts, Q.Q_PURIFY_OPTS);

const renderedCalls = [];
const el = (tag, attrs, ...kids) => ({tag, attrs: attrs || {}, kids: kids.flat(Infinity).filter(k => k != null)});
const renderQuestionMarkdown = (body, cls) => { renderedCalls.push([cls, body]); return el("div", { class: cls + " qmd" }, body); };
const md = text => [text], age = s => `${s}s`, taskCard = t => t, memo = {}, render = () => {};
const quest = {drafts: new Map(), choice: new Map(), state: new Map()};
eval(fn("questionCard") + "\nglobalThis.questionCard = questionCard;");
questionCard(
  {id: 11, topic: "t1", task_id: null, created_at: 100, time: "10:00", text: structured, options: ["strict", "soft"],
   asker: "Hector", state: "waiting_owner",
   thread: [{id: 12, author: "owner", who: "Wolf", text: "What about **CI**?", created_at: 110},
            {id: 13, author: "agent", who: "Hector", text: "- All green\n- Zero flakes", created_at: 120}]},
  {t: 130, tasks: []});
assert.deepEqual(renderedCalls, [
  ["qbody md", structured],
  ["md", "What about **CI**?"],
  ["md", "- All green\n- Zero flakes"],
]);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)

    def node_cards(self, script: str) -> None:
        subprocess.run(["node", "-e", QUESTION_DOM + script, str(PAGE)], check=True)

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_question_card_is_above_the_askers_cli_or_the_team_card(self) -> None:
        self.node_cards(r"""
// Two askers, two cards: Ada's CLI card is on the canvas, Bob's is not.
show([ask(2, "Bob", 20), ask(1, "Ada", 10), ask(3, "Ada", 30)]);
assert.deepEqual(shape(), [["question:Bob", "team", "prs"], ["tasks", "question:Ada", "term:t/ada", "alerts"]]);
const ada = quest.cards.get("Ada");
assert.deepEqual(ada.box.querySelectorAll("textarea").map(n => n.dataset.qid), ["1", "3"]);  // oldest first
assert.deepEqual(ada.head.children.map(n => n.text), ["Question · Ada", "2", "t · 90s"]);
assert.deepEqual(quest.cards.get("Bob").head.children.map(n => n.text), ["Question · Bob", "t · 80s"]);
// It follows the CLI card: moved, closed (above the Team card then), opened again. The other cards stay.
canvas = [["term:t/ada", "team", "prs"], ["tasks", "alerts"]]; place();
assert.deepEqual(shape(), [["question:Bob", "question:Ada", "term:t/ada", "team", "prs"], ["tasks", "alerts"]]);
canvas = [["prs"], ["team", "tasks"]]; place();
assert.deepEqual(shape(), [["prs"], ["question:Ada", "question:Bob", "team", "tasks"]]);
// The plan it is placed in is not changed (the saved layout has no question card).
const plan = { phone: false, cols: [{ id: 0, width: 5, cards: [{ id: "team", h: null }] }] }, before = JSON.stringify(plan);
questionPlace(plan, questionsOpen(snap));
assert.equal(JSON.stringify(plan), before);
// No Team card: the first column. No column at all: one for the questions.
canvas = [["prs"], ["tasks"]]; place();
assert.deepEqual(shape(), [["question:Ada", "question:Bob", "prs"], ["tasks"]]);
canvas = []; place();
assert.deepEqual(shape(), [["question:Ada", "question:Bob"]]);
// A question of a team the filter hides: its CLI card is not on the canvas; the card is.
canvas = [["team"], ["term:t/ada"]];
show([ask(9, "Ada", 5, { topic: "other" })]);
assert.deepEqual(shape(), [["question:Ada", "team"], ["term:t/ada"]]);
// A phone: first of all, also with the CLI card open.
phone = true; canvas = [["team", "term:t/ada", "prs"]];
show([ask(1, "Ada", 10), ask(2, "Bob", 20)]);
assert.deepEqual(shape(), [["question:Ada", "question:Bob", "team", "term:t/ada", "prs"]]);
""")

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_question_card_goes_when_its_last_question_does(self) -> None:
        self.node_cards(r"""
show([ask(1, "Ada", 10), ask(3, "Ada", 30), ask(2, "Bob", 20)]);
const box = quest.cards.get("Ada").box;
assert.deepEqual([ids.qbtn.hidden, ids.qbadge.text, document.title], [false, "3", "(3) dasteam"]);
// Answered here: gone before the next snapshot; the card stays, the same element, for its other question.
quest.state.set(1, { done: true }); show(snap.questions);
assert.deepEqual([quest.cards.get("Ada").box === box, box.querySelectorAll("textarea").map(n => n.dataset.qid)], [true, ["3"]]);
// One waiting on the agent stays, and is not counted.
show([ask(3, "Ada", 30, { state: "waiting_agent" }), ask(2, "Bob", 20)]);
assert.deepEqual([shape()[1], ids.qbadge.text, document.title], [["tasks", "question:Ada", "term:t/ada", "alerts"], "1", "(1) dasteam"]);
// Withdrawn, or gone from the snapshot: the card leaves the page, not into the hidden area.
show([ask(2, "Bob", 20)]);
assert.deepEqual([shape()[1], box.parentNode, hidden.children.length], [["tasks", "term:t/ada", "alerts"], null, 0]);
show([]);
assert.deepEqual([shape(), ids.qbtn.hidden, ids.qbadge.text, document.title], [canvas, true, "", "dasteam"]);
assert.equal(quest.cards.size, 0);
""")

    @unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
    def test_question_arrival_pulses_the_badge_and_a_click_goes_to_the_card(self) -> None:
        self.node_cards(r"""
// What is there on load does not pulse; an arrival does once; a rebuild (age, tasks) does not again.
const terminal = document.activeElement = new Node("textarea");
let pulses = 0;
const add = ids.qbtn.classList.add; ids.qbtn.classList.add = c => { if (c === "pulse") pulses++; add(c); };
show([ask(1, "Ada", 10, { state: "waiting_agent" })]); assert.equal(pulses, 0);
show([ask(1, "Ada", 10, { state: "waiting_agent" }), ask(2, "Bob", 20)]); assert.equal(pulses, 1);
show(snap.questions); assert.equal(pulses, 1);
// The focus stays where the owner types.
assert.equal(document.activeElement, terminal);
// A click: the first card with a question waiting on the owner, below the header; its first control.
questionsReveal();
const bob = quest.cards.get("Bob").box;
assert.deepEqual([bob.scrolled, bob.style.scrollMarginTop, quest.cards.get("Ada").box.scrolled], [1, "78px", undefined]);
assert.deepEqual([document.activeElement.dataset.qid, document.activeElement.dataset.qctl], ["2", "opt:yes"]);
// A rebuild keeps the focus on its control, and the caret in the answer being typed.
show(snap.questions);
assert.deepEqual([document.activeElement.dataset.qctl, bob.contains(document.activeElement)], ["opt:yes", true]);
const text = bob.querySelectorAll("textarea")[0];
document.activeElement = Object.assign(text, { selectionStart: 2, selectionEnd: 4 });
show([ask(4, "Ada", 1), ...snap.questions]);
assert.notEqual(document.activeElement, text);
assert.deepEqual([document.activeElement.dataset.qctl, document.activeElement.range, pulses], ["text", [2, 4], 2]);
// Only one waiting on the agent: its card all the same.
show([ask(1, "Ada", 10, { state: "waiting_agent" })]);
questionsReveal();
assert.equal(quest.cards.get("Ada").box.scrolled, 1);
assert.match(page, /getElementById\("qbtn"\)\.addEventListener\("click", questionsReveal\)/);
// The browser's record of the popup is neither read nor written.
assert.ok(!page.includes("dasteam-questions-shown"));
""")


if __name__ == "__main__":
    unittest.main()
