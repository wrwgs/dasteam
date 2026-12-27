# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Page tests for the chat composer's prompt history: stepping with Up and Down, and the list."""

from __future__ import annotations

import json
import shutil
import subprocess
import unittest
from pathlib import Path

from dasteam.adapters.chat import CHAT_ADAPTERS

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
CHAT_VIEW_TESTS = Path(__file__).resolve().parent / "test_chat_view.py"
HARNESS_START = 'CHAT_JS = r"""'
HARNESS_END = 'const c = card("Mars");'


def chat_harness() -> str:
    """The fake page of the chat-view tests (its DOM, storage and `card`), without their assertions."""
    source = CHAT_VIEW_TESTS.read_text(encoding="utf-8")
    return source.split(HARNESS_START, 1)[1].split(HARNESS_END, 1)[0]


HISTORY_JS = r"""
assert.equal(typeof age, "function", "the harness brings the page's own `age`, which the list's rows use");
const open = name => {
  const c = card(name);
  T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
  const box = c.chatInput;
  box.setSelectionRange = (a, b) => { box.selectionStart = a; box.selectionEnd = b; };
  box.selectionStart = box.selectionEnd = 0;
  return c;
};
const key = (c, k, more) => {
  const ev = { key: k, taken: false, preventDefault() { this.taken = true; }, stopPropagation() {}, ...(more || {}) };
  c.chatInput.on.keydown(ev);
  return ev;
};
const type = (c, text, at) => {
  c.chatInput.value = text;
  c.chatInput.selectionStart = c.chatInput.selectionEnd = at == null ? text.length : at;
  c.chatInput.on.input();
};
// The fake box does not move its caret when it is emptied: the test does.
const enter = c => { key(c, "Enter"); c.chatInput.selectionStart = c.chatInput.selectionEnd = c.chatInput.value.length; clock += 10; };
const send = (c, text) => { type(c, text); enter(c); };
const state = c => [c.chatInput.value, c.chatInput.selectionStart, c.chatHistInfo.hidden ? "" : c.chatHistInfo.textContent];
const rows = c => c.chatHistBox.children.map(r => (!r.children.length ? [r.textContent] : r.children.map(n => (n.tag === "span" && n.children.length
  ? n.children.map(m => (m.tag === "mark" ? "[" + m.textContent + "]" : m.textContent)).join("") : n.textContent))));
const ESC = " · Esc returns to your draft";

// Up on an empty box recalls the last prompt, the caret at its end; Up again the one before; Down
// comes back, and past the newest the box is empty again.
const c = open("Mars");
assert.equal(key(c, "ArrowUp").taken, false, "no history: Up is the box's own");
send(c, "check the gateway logs");
send(c, "restart the bridge");
send(c, "restart the bridge");   // an immediate duplicate is one entry
send(c, "run the suite");
assert.equal(sent.length > 0, true);
assert.deepEqual(termChatHistList(c).map(e => e.text), ["check the gateway logs", "restart the bridge", "run the suite"]);
assert.deepEqual(JSON.parse(stored.get("dasteam-chat-history:t-Mars")).map(e => e.text), ["check the gateway logs", "restart the bridge", "run the suite"]);
assert.deepEqual(state(c), ["", 0, ""]);
assert.equal(key(c, "ArrowUp").taken, true);
assert.deepEqual(state(c), ["run the suite", 13, "history 1 of 3" + ESC]);
key(c, "ArrowUp");
assert.deepEqual(state(c), ["restart the bridge", 18, "history 2 of 3" + ESC]);
key(c, "ArrowUp"); key(c, "ArrowUp");
assert.deepEqual(state(c), ["check the gateway logs", 22, "history 3 of 3" + ESC], "the oldest stays");
key(c, "ArrowDown"); key(c, "ArrowDown");
assert.deepEqual(state(c), ["run the suite", 13, "history 1 of 3" + ESC]);
assert.equal(key(c, "ArrowDown").taken, true);
assert.deepEqual(state(c), ["", 0, ""], "past the newest: the draft");
assert.equal(key(c, "ArrowDown").taken, false, "Down outside stepping is the box's own");
// A modifier leaves the arrows alone.
for (const more of [{ shiftKey: true }, { ctrlKey: true }, { metaKey: true }]) assert.equal(key(c, "ArrowUp", more).taken, false);
// Nothing steps while the IME composes.
assert.equal(key(c, "ArrowUp", { isComposing: true }).taken, false);
assert.deepEqual(state(c), ["", 0, ""]);

// Esc returns to the draft; Enter sends a recalled entry as usual.
key(c, "ArrowUp"); key(c, "ArrowUp");
assert.equal(key(c, "Escape").taken, true);
assert.deepEqual(state(c), ["", 0, ""]);
assert.equal(key(c, "Escape").taken, false, "Esc outside stepping is not the history's");
key(c, "ArrowUp"); key(c, "ArrowUp");
let before = sent.length;
enter(c);
assert.equal(sent.length > before, true);
assert.deepEqual(state(c), ["", 0, ""]);
assert.deepEqual(termChatHistList(c).map(e => e.text), ["check the gateway logs", "restart the bridge", "run the suite", "restart the bridge"]);

// Up in the middle of a multi-line draft moves the caret and recalls nothing; on its first line it
// steps (filtered by the draft), and Down on its last line only while stepping.
type(c, "one\ntwo\nthree", 5);
assert.equal(key(c, "ArrowUp").taken, false);
assert.equal(key(c, "ArrowDown").taken, false);
assert.deepEqual(state(c), ["one\ntwo\nthree", 5, ""]);
// A selection is the arrows' own.
c.chatInput.selectionStart = 0; c.chatInput.selectionEnd = 3;
assert.equal(key(c, "ArrowUp").taken, false);

// Filtered Up: with typed text, only the entries that hold every word of it, newest first; Down
// past the newest restores the text and the caret exactly.
type(c, "the BRIDGE", 3);
assert.equal(key(c, "ArrowUp").taken, true);
assert.deepEqual(state(c), ["restart the bridge", 18, "history 1 of 2 matching 'the BRIDGE'" + ESC]);
key(c, "ArrowDown");
assert.deepEqual(state(c), ["the BRIDGE", 3, ""]);
type(c, "the", 1);
key(c, "ArrowUp");
assert.deepEqual(state(c), ["restart the bridge", 18, "history 1 of 4 matching 'the'" + ESC]);
key(c, "ArrowUp");
assert.deepEqual(state(c), ["run the suite", 13, "history 2 of 4 matching 'the'" + ESC]);
// Editing a recalled entry makes it the new draft: stepping is over, history is unchanged.
type(c, "run the suite twice");
assert.deepEqual(state(c), ["run the suite twice", 19, ""]);
assert.equal(termChatHistList(c).length, 4);
// Nothing matches what is typed: the line says so, and the box keeps its text.
assert.equal(key(c, "ArrowUp").taken, true);
assert.deepEqual(state(c), ["run the suite twice", 19, "no history matching 'run the suite twice'"]);
type(c, "");
assert.deepEqual(state(c), ["", 0, ""]);

// Transcript prompts and local prompts merge in time order. A prompt that this browser sent and the
// transcript shows is one entry; mail, notices and tool calls are no history.
const v = open("Venus");
clock = 2000000;
T.termChatApply(v, { events: [
  { kind: "user", text: "typed in the terminal, early", ts: clock - 500 },
  { kind: "notice", notice_kind: "team_mail", label: "mail", text: "a mail is no prompt", ts: clock - 450 },
  { kind: "assistant", text: "an answer", ts: clock - 440 },
  { kind: "turn", state: "end", ts: clock - 430 },
] });
send(v, "sent here, first");            // at clock
T.termChatApply(v, { events: [{ kind: "user", text: "sent here, first", ts: clock - 8 }, { kind: "turn", state: "end", ts: clock - 5 }] });
clock += 100;
T.termChatApply(v, { events: [{ kind: "user", text: "typed in the terminal, late", ts: clock }, { kind: "turn", state: "end", ts: clock + 1 }] });
clock += 100;
send(v, "sent here, last");
assert.deepEqual(termChatHistList(v).map(e => e.text),
                 ["typed in the terminal, early", "sent here, first", "typed in the terminal, late", "sent here, last"]);
// What this browser kept and the transcript no longer shows is still history.
stored.set("dasteam-chat-history:t-Venus", JSON.stringify([{ text: "from last week", at: 1000 }, ...JSON.parse(stored.get("dasteam-chat-history:t-Venus"))]));
assert.equal(termChatHistList(v)[0].text, "from last week");
// At most 200 entries, each at most 20,000 characters: a longer one is kept cut, and marked.
const many = open("Many");
stored.set("dasteam-chat-history:t-Many", JSON.stringify(Array.from({ length: 230 }, (_, i) => ({ text: "prompt " + i, at: 1000 + i }))));
assert.deepEqual([termChatHistList(many).length, termChatHistList(many)[0].text], [200, "prompt 30"]);
send(many, "x".repeat(20500));
assert.equal(JSON.parse(stored.get("dasteam-chat-history:t-Many")).length, 200);
const long = termChatHistList(many).pop();
assert.deepEqual([long.text.length, long.cut], [20000, true]);
key(many, "ArrowUp");
assert.equal(many.chatHistInfo.textContent, "history 1 of 200 (cut)" + ESC);
key(many, "Escape");
// A broken store is no history, and no error.
stored.set("dasteam-chat-history:t-Many", "{not json");
assert.deepEqual(termChatHistList(many), []);

// The list: Alt+Up opens it over the composer, the box is its query field, the draft is kept aside.
clock += 50;
assert.equal(v.chatHistBtn.title, "Search prompt history (Alt+↑)");
assert.deepEqual([v.chatHistBox.hidden, v.chatInput.getAttribute("placeholder")], [true, "Message Venus"]);
type(v, "a draft", 2);
before = sent.length;
assert.equal(key(v, "ArrowUp", { altKey: true }).taken, true);
assert.deepEqual([v.chatHistBox.hidden, v.chatInput.getAttribute("placeholder"), v.chatInput.value], [false, "Search prompt history", "a draft"]);
assert.deepEqual(rows(v), [["no prompt matches"]], "it starts filtered by the text in the box");
assert.equal(v.chatSendBtn.disabled, true, "a query is not sent");
assert.equal(v.chatHint.textContent, "↑↓ select · Enter inserts · Esc closes", "the hint names the list's keys");
v.chatSendBtn.click();
key(v, "Enter");
assert.deepEqual([sent.length, v.chatHistBox.hidden], [before, false], "Enter on no match does nothing");
// An empty query lists the newest first, with their age.
type(v, "");
assert.deepEqual(rows(v), [["sent here, last", "1m"], ["typed in the terminal, late", "3m"], ["sent here, first", "5m"],
                           ["typed in the terminal, early", "13m"], ["from last week", "23.2d"]]);
assert.deepEqual(v.chatHistBox.children.map(r => r.className), ["tchat-hist-row sel", ...Array(4).fill("tchat-hist-row")]);
// Two words, any order, case ignored; the match is marked.
type(v, "TERMINAL typed");
assert.deepEqual(rows(v), [["[typed] in the [terminal], late", "3m"], ["[typed] in the [terminal], early", "13m"]]);
// Down and Up move the selection, and stay inside.
assert.equal(key(v, "ArrowDown").taken, true);
key(v, "ArrowDown");
assert.deepEqual(v.chatHistBox.children.map(r => r.getAttribute("aria-selected")), ["false", "true"]);
assert.equal(v.chatInput.getAttribute("aria-activedescendant"), "t-Venus-hist-1");
// Enter puts the selected entry in the box as the draft. It is not sent.
assert.equal(key(v, "Enter").taken, true);
assert.deepEqual([v.chatInput.value, v.chatInput.selectionStart, v.chatHistBox.hidden, sent.length, v.chatInput.getAttribute("placeholder"), v.chatSendBtn.disabled],
                 ["typed in the terminal, early", 28, true, before, "Message Venus", false]);
assert.equal(v.chatHint.textContent, "Enter sends · Shift+Enter new line");
// Esc closes the list and restores the draft and the caret; so does the button, and a press outside.
type(v, "my draft", 3);
v.chatHistBtn.click();
assert.equal(v.chatHistBox.hidden, false);
type(v, "sent");
assert.equal(rows(v).length, 2);
assert.equal(key(v, "Escape").taken, true);
assert.deepEqual([...state(v), v.chatHistBox.hidden], ["my draft", 3, "", true]);
v.chatHistBtn.click(); type(v, "late");
v.chatHistBtn.click();
assert.deepEqual([...state(v), v.chatHistBox.hidden], ["my draft", 3, "", true]);
v.chatHistBtn.click(); type(v, "late");
termChatHistPointer({ target: v.chatLog });
assert.deepEqual([...state(v), v.chatHistBox.hidden], ["my draft", 3, "", true]);
// Tab inserts as Enter does; a click on a row too.
type(v, "");
key(v, "ArrowUp", { altKey: true });
key(v, "ArrowDown");
assert.equal(key(v, "Tab").taken, true);
assert.deepEqual([v.chatInput.value, v.chatHistBox.hidden, sent.length], ["typed in the terminal, late", true, before]);
type(v, "");
v.chatHistBtn.click();
v.chatHistBox.children[2].on.click();
assert.deepEqual([v.chatInput.value, v.chatHistBox.hidden, sent.length], ["sent here, first", true, before]);
type(v, "");
// A multi-line entry shows its first line and how many more; a match further down is shown after it.
send(v, "look at this\nthe second line has the needle\nand a third");
key(v, "ArrowUp", { altKey: true });
assert.deepEqual(rows(v)[0], ["look at this", "+2 lines", "10s"]);
type(v, "needle");
assert.deepEqual(rows(v), [["look at this  …  the second line has the [needle]", "+2 lines", "10s"]]);
key(v, "Escape");
// Stop stays Stop while the list is open and the member works.
T.termChatApply(v, { events: [{ kind: "turn", state: "start", ts: clock }] });
key(v, "ArrowUp", { altKey: true });
assert.deepEqual([v.chatSendBtn.getAttribute("aria-label"), v.chatSendBtn.disabled], ["Stop", false]);
key(v, "Escape");
T.termChatApply(v, { events: [{ kind: "turn", state: "end", ts: clock + 1 }] });
// One list at most: opening another card's closes this one and restores its draft.
type(v, "kept", 1);
key(v, "ArrowUp", { altKey: true });
type(v, "x");
type(c, "");
key(c, "ArrowUp", { altKey: true });
assert.deepEqual([...state(v), v.chatHistBox.hidden, c.chatHistBox.hidden], ["kept", 1, "", true, false]);
key(c, "Escape");
type(v, "");

// Nothing steps, and no list opens, while a prompt.md chip is in the box or the prompt.md card is open.
const text = Array.from({ length: 14 }, (_, i) => "line " + i).join("\n");
v.chatFromPrompt = true;
type(v, text, 0);
assert.equal(v.chatFold.hidden, false, "the chip shows");
assert.equal(key(v, "ArrowUp").taken, false);
assert.equal(key(v, "ArrowUp", { altKey: true }).taken, false);
v.chatHistBtn.click();
assert.deepEqual([v.chatInput.value, v.chatHistBox.hidden, v.chatHistInfo.hidden], [text, true, true]);
type(v, "");
v.prompt = { loading: true };
assert.equal(key(v, "ArrowUp").taken, false);
assert.equal(key(v, "ArrowUp", { altKey: true }).taken, false);
v.prompt = null;
assert.equal(key(v, "ArrowUp").taken, true);
key(v, "Escape");

// A recalled entry of several lines: Up and Down step on at once, the caret at its end, as in a shell.
const m = open("Multi");
send(m, "first");
send(m, "second\nhas three\nlines");
send(m, "third\ntwo lines");
key(m, "ArrowUp");
assert.deepEqual(state(m), ["third\ntwo lines", 15, "history 1 of 3" + ESC]);
assert.equal(key(m, "ArrowUp").taken, true, "not on the first line, and yet the entry before");
assert.deepEqual(state(m), ["second\nhas three\nlines", 22, "history 2 of 3" + ESC]);
key(m, "ArrowUp");
assert.deepEqual(state(m), ["first", 5, "history 3 of 3" + ESC]);
key(m, "ArrowDown"); key(m, "ArrowDown");
assert.deepEqual(state(m), ["third\ntwo lines", 15, "history 1 of 3" + ESC]);
key(m, "ArrowUp");
// The caret was moved (a click, Left or Right): the arrows move the caret again, but on the edge lines.
m.chatInput.selectionStart = m.chatInput.selectionEnd = 10;
assert.equal(key(m, "ArrowUp").taken, false);
assert.equal(key(m, "ArrowDown").taken, false);
assert.deepEqual(state(m), ["second\nhas three\nlines", 10, "history 2 of 3" + ESC]);
m.chatInput.selectionStart = m.chatInput.selectionEnd = 3;
assert.equal(key(m, "ArrowDown").taken, false, "on the first line Down is the caret's");
assert.equal(key(m, "ArrowUp").taken, true, "and Up steps");
assert.deepEqual(state(m), ["first", 5, "history 3 of 3" + ESC]);
// An edit makes it the draft: no stepping from the middle of it.
key(m, "ArrowDown");
type(m, "second\nhas three\nlines, edited");
assert.equal(key(m, "ArrowDown").taken, false);
assert.deepEqual(state(m), ["second\nhas three\nlines, edited", 30, ""]);
type(m, "");
// While the line shows where stepping is, the hint is hidden: neither is cut for the other.
assert.equal(m.chatHint.hidden, false);
key(m, "ArrowUp");
assert.deepEqual([m.chatHistInfo.hidden, m.chatHint.hidden], [false, true]);
key(m, "Escape");
assert.deepEqual([m.chatHistInfo.hidden, m.chatHint.hidden], [true, false]);
type(m, "nothing has this");
key(m, "ArrowUp");
assert.deepEqual([m.chatHistInfo.textContent, m.chatHint.hidden], ["no history matching 'nothing has this'", true]);
type(m, "");
assert.equal(m.chatHint.hidden, false);

// The hint names the keys only on a card with the room.
assert.equal(v.chatHint.textContent, "Enter sends · Shift+Enter new line");
termChatHistHint(v, 520);
assert.equal(v.chatHint.textContent, "Enter sends · Shift+Enter new line · ↑ history · Alt+↑ search");
termChatHistHint(v, 519);
assert.equal(v.chatHint.textContent, "Enter sends · Shift+Enter new line");
// No key that a browser uses is taken: Ctrl+R and Ctrl+S are the browser's.
for (const k of ["r", "s"]) assert.equal(key(v, k, { ctrlKey: true }).taken, false);
assert.equal(v.chatHistBox.hidden, true);
"""


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class TestChatHistoryJS(unittest.TestCase):
    def test_prompt_history(self) -> None:
        inputs = json.dumps({cli: dict(adapter.input) for cli, adapter in CHAT_ADAPTERS.items()})
        harness = chat_harness()
        self.assertIn("const card = ", harness)
        proc = subprocess.run(
            ["node", "-e", harness + HISTORY_JS, str(PAGE), inputs],
            capture_output=True,
            text=True,
            timeout=15,
        )
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")


if __name__ == "__main__":
    unittest.main()
