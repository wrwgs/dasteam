# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The chat view's references: `#9502` in the transcript's text is a link, and a click opens an overlay
at the reference that shows the task or the mail with that number (docs/dashboard.md)."""

from __future__ import annotations

import json
import re
import shutil
import subprocess
import unittest

from dasteam.managed.bridge import CHAT_MAIL_BODY_MAX
from dasteam.adapters.chat import CHAT_ADAPTERS
from tests.test_chat_view import CHAT_JS, PAGE

# The chat view test's page harness (its DOM, its stubs), up to where it evaluates the page's script.
_CUT = "\nconst opened = [];"
assert CHAT_JS.count(_CUT) == 1, "the chat view test's harness must be found"

REFS_JS = CHAT_JS.split(_CUT)[0] + r"""
// Every listener of an event is called, as in a browser: the overlay is not the only one that listens.
const listen = on => (type, f) => { const had = on[type]; on[type] = had ? ev => { had(ev); f(ev); } : f; };
// What the overlay needs of a page: classes, a place, the focus, and the element it is drawn in.
const document = {
  activeElement: null, on: {}, rows: {},
  getElementById: id => (id === "refp" ? refp : null),
  querySelector: sel => document.rows[sel] || null,
  addEventListener: (type, f) => listen(document.on)(type, f),
};
window.on = {};
window.addEventListener = listen(window.on);
window.innerWidth = 1280; window.innerHeight = 800;
Object.defineProperty(Node.prototype, "classList", { get() {
  const n = this, list = () => n.className.split(" ").filter(Boolean);
  const set = (cls, on) => { n.className = [...list().filter(x => x !== cls), ...(on ? [cls] : [])].join(" "); };
  return { contains: cls => list().includes(cls), add: cls => set(cls, true), remove: cls => set(cls, false),
           toggle: (cls, on) => set(cls, on === undefined ? !list().includes(cls) : on) };
} });
Object.defineProperty(Node.prototype, "style", { get() { return (this._style ||= {}); } });
Node.prototype.contains = function (n) { for (; n; n = n.parentNode) if (n === this) return true; return false; };
Node.prototype.closest = function () { for (let n = this; n; n = n.parentNode) if (n.hidden) return n; return null; };
Node.prototype.getBoundingClientRect = function () { return this.rect || { left: 0, right: 0, top: 0, bottom: 0 }; };
Node.prototype.focus = function () { this.focused = (this.focused || 0) + 1; document.activeElement = this; };
Node.prototype.querySelectorAll = function () { return this.all().filter(n => (n.tag === "button" && !n.disabled) || (n.tag === "a" && n.getAttribute("tabindex"))); };
Node.prototype.scrollIntoView = function () { this.scrolled = (this.scrolled || 0) + 1; };
// A browser draws a null child as the text "null": the overlay's body is given none.
const replaceKids = Node.prototype.replaceChildren;
Node.prototype.replaceChildren = function (...kids) {
  if (this.className === "refp-body") assert.ok(kids.every(Boolean), "no empty child in the overlay's body");
  return replaceKids.apply(this, kids);
};
const refp = new Node("div");
const pick = re => { const m = page.match(re); assert.ok(m, "the page must have " + re); return m[0]; };
const TASK_STATE_COLOR = { in_progress: "green", blocked: "red", assigned: "yellow", done: "faint" };
let layoutHas = new Set(["tasks", "messages"]);
const details = [];
const openDetail = (kind, id) => { details.push([kind, id]); };
const closed = [];
const explorerClose = () => { closed.push("explorer"); };
const hideCard = () => { closed.push("card"); };
const prHref = url => url;
const fileSize = n => n + " B";
const opened = [];
const froms = [];  // the opener each file was asked with
const openFile = (c, path, at, opts) => { opened.push([c.name, path, at]); froms.push(opts.from); };
const popFrom = page.indexOf("// An anchored popover"), popTo = page.indexOf("// The file explorer (docs/dashboard.md");
assert.ok(popFrom > 0 && popTo > popFrom, "the popover's functions must be found in the page");
eval(pick(/^function age\(s\) \{[\s\S]*?^\}/m) + "\n" + page.slice(popFrom, popTo) + page.slice(pathFrom, pathTo) + page.slice(speechFrom, speechTo) + page.slice(from, to)
  + "\nglobalThis.T = { termRef, termChatRefParts, termChatLinkParts, termChatPathTree, termRefOpen, termRefClose, termRefPosition, termRefPlace, termChatApply, termChatMount, popPlace };");

const CAP = Number(process.argv[3]);
let clock = 1000000;
const INPUT = JSON.parse(process.argv[2]);
const card = name => {
  const c = {
    id: "t-" + name, name, topic: "dasteam", cli: "claude", view: "terminal", chatAvailable: false, chatWaiting: false, chatStick: true,
    chatEvents: [], chatResults: Object.create(null), chatQueued: [], chatNow: () => clock * 1000,
    host: new Node("div"), note: new Node("div"), heard: new Node("div"), mic: new Node("button"),
    xt: { focus() {} }, ws: { readyState: 1, send() {} },
  };
  T.termChatMount(c);
  T.termChatApply(c, { available: true, cli: "claude", input: INPUT.claude });
  return c;
};
const settle = async () => { for (let i = 0; i < 20; i++) await new Promise(r => setImmediate(r)); };
const refsOf = n => n.all().filter(x => x.className.split(" ").includes("tchat-ref"));
const flat = n => (n.children.length ? n.children.map(flat).join("") : n.textContent);
const ids = (text, ctx = { dir: null }) => (T.termChatLinkParts(text, ctx) || []).filter(x => typeof x !== "string" && x.ref).map(x => x.text);

// --- What is a reference --------------------------------------------------------------------------
// A task's number and a mail's are written the same way, and both are links: in prose, in brackets,
// at the start of a line, in a list, more than one in a text.
assert.deepEqual(ids("see #9502 and the mail #123522."), ["#9502", "#123522"]);
assert.deepEqual(ids("#9502: done (#9503), [#9504]\n- #9505\n* #9506, #9507"), ["#9502", "#9503", "#9504", "#9505", "#9506", "#9507"]);
assert.deepEqual(T.termChatLinkParts("see #9502.", { dir: null }), ["see ", { text: "#9502", ref: 9502 }, "."]);
// Three to nine digits; not a part of a word or of a longer number.
assert.deepEqual(ids("#12 #123 #123456789 #1234567890 #12a #a12 #123abc"), ["#123", "#123456789"]);
// A number that GitHub gave is none: `PR #513` and `owner/repo#513` stay as they are.
for (const text of ["PR #513 is green", "PR 513 is green", "PRs #513", "pull request #513", "wrwgs/dasteam#513", "issue #513", "abc#123", "a_b#123"]) {
  assert.deepEqual(ids(text), [], text);
}
// Nor is the fragment of a URL, what follows a path, a heading's marker, an entity, a colour.
assert.deepEqual(ids("at https://example.com/page#123 and https://example.com/a/#1234 (see #9502)"), ["#9502"]);
assert.deepEqual(ids("src/dasteam/cli.py#123 and notes.md#456 and # 123 and ## 1234 and &#1234; and ##1234"), []);
assert.deepEqual(ids("color: #333; background: #000000; fill:#123"), []);
assert.deepEqual(ids("```#123"), []);
// A text with a path and a reference has both links, in the text's order; the text is unchanged.
{
  const parts = T.termChatLinkParts("#9502 changed src/dasteam/cli.py:12, see mail #123522", { dir: null });
  assert.deepEqual(parts.filter(x => typeof x !== "string").map(x => x.ref || x.path), [9502, "src/dasteam/cli.py", 123522]);
  assert.equal(parts.map(x => (typeof x === "string" ? x : x.text)).join(""), "#9502 changed src/dasteam/cli.py:12, see mail #123522");
}
// A text with neither is the element it was.
assert.equal(T.termChatLinkParts("nothing here, version 1.2.3 and # 12", { dir: null }), null);

// Rendered Markdown: a paragraph, a list item, a code span and a table cell have the link, in their
// own element; a heading's text and a link that is there already are left alone.
{
  const tx = v => ({ nodeType: 3, nodeValue: v, className: "", all() { return [this]; } });
  const E = (tag, ...kids) => {
    const n = new Node(tag); n.nodeType = 1; n.tagName = tag.toUpperCase(); n.append(...kids);
    Object.defineProperty(n, "childNodes", { get() { return this.children; } });
    return n;
  };
  const url = E("a", tx("#9999"));
  const doc = E("div",
    E("h1", tx("123")),
    E("p", tx("Task #9502 is done, PR #513 is open.")),
    E("ul", E("li", tx("#9503")), E("li", tx("mail "), E("code", tx("#123522")))),
    E("table", E("tr", E("td", tx("#9504")), E("td", tx("ok")))),
    E("p", url, tx(" is a link already")));
  T.termChatPathTree(doc, { dir: null });
  assert.deepEqual(refsOf(doc).map(a => [a.textContent, a.getAttribute("data-ref"), a.parentNode.tag]),
    [["#9502", "9502", "p"], ["#9503", "9503", "li"], ["#123522", "123522", "code"], ["#9504", "9504", "td"]]);
  assert.deepEqual(refsOf(doc).map(a => [a.tag, a.getAttribute("role"), a.getAttribute("tabindex")])[0], ["a", "link", "0"]);
  assert.deepEqual([url.children.length, url.children[0].nodeValue], [1, "#9999"]);
}

// --- The overlay ----------------------------------------------------------------------------------
const task = {
  id: 9502, topic: "dasteam", title: "Chat view: the file explorer is an overlay", state: "in_progress", kind: "task", priority: "high",
  owner_disp: "Venus.overlay", assigner_disp: "Venus", created_at: clock - 7200, updated_at: clock - 300,
  summary: "One popover at its opener; see src/dasteam/tui/web_page.html",
  brief: { goal: "The explorer opens where it was asked for", done: "One green PR" }, pr: "https://github.com/wrwgs/dasteam/pull/517",
  events: [], earlier: 0, earlier_messages: 2,
  messages: [1, 2, 3, 4].map(i => ({ id: 123500 + i, sender_disp: i % 2 ? "Venus" : "Venus.overlay", to: [i % 2 ? "Venus.overlay" : "Venus"], cc: [],
    kind: i === 4 ? "result" : "note", subject: "mail " + i, created_at: clock - 600 * (5 - i), body: "b" + i, artifacts: [] })),
};
const mail = {
  id: 123522, topic: "dasteam", origin_topic: null, sender_disp: "Venus", kind: "result", priority: "normal", subject: "PR 517 is green",
  reply_to: null, task_id: 9502, broadcast: 0, created_at: clock - 90, to: ["Mars"], cc: ["Neptune"],
  body: "Merged in #9502; the test is tests/test_multi_file_cards.py and the mail before was #123504.",
  artifacts: [{ id: 7, path: "artifacts/dasteam/run.log", name: "run.log", size_bytes: 2048 }], acks: [], thread: [],
};
const store = { tasks: { 9502: task }, mails: { 123522: mail, 123504: { ...mail, id: 123504, subject: "mail 4", task_id: null, artifacts: [], cc: [], body: "x".repeat(CAP + 500) } } };
const asked = [];
let down = null;  // the status the page's server answers with, when it is not well
fetch = async url => {
  asked.push(url);
  if (down === "gone") throw new TypeError("fetch failed");
  const m = /^api\/(task|message)\/(\d+)$/.exec(url);
  assert.ok(m, "only the page's two read routes are asked: " + url);
  const hit = (m[1] === "task" ? store.tasks : store.mails)[m[2]];
  const answer = (status, body) => ({ status, ok: status === 200, json: async () => body });
  if (down) return answer(down, { error: "store busy: database is locked" });
  return hit ? answer(200, hit) : answer(404, { error: "no such " + m[1] });
};

(async () => {
  const c = card("Mars");
  T.termChatApply(c, { reset: true, waiting: false, events: [
    { kind: "user", text: "What about #9502 and the mail #123522? And #700 and #800800?", ts: clock - 9 }] });
  const x = T.termRef;
  const user = c.chatLog.all().find(n => n.className === "tchat-user");
  const [aTask, aMail, aNone, aBoth] = refsOf(user);
  assert.deepEqual(refsOf(user).map(a => a.textContent), ["#9502", "#123522", "#700", "#800800"]);
  assert.equal(asked.length, 0, "nothing is asked to make the links");
  aTask.rect = { left: 300, right: 340, top: 100, bottom: 118 };
  aMail.rect = { left: 500, right: 560, top: 740, bottom: 758 };
  const fire = (type, target, more = {}) => { let stopped = false; c.chatLog.on[type]({ type, target, preventDefault() { stopped = true; }, ...more }); return stopped; };
  const inside = (type, target, more = {}) => refp.on[type]({ type, target, preventDefault() {}, stopPropagation() {}, ...more });
  const shown = () => x.els.body.children.map(n => n.shownText);
  const what = () => x.els.what.textContent;

  // A click opens the overlay at the reference: its top left 4 px under the reference's bottom left,
  // 420 px wide. It says "loading…" at once, and asks the page's server for the task and the mail.
  assert.equal(fire("click", aTask), true);
  assert.deepEqual([x.open, refp.classList.contains("on"), refp.style.left, refp.style.top, refp.style.width], [true, true, "300px", "122px", "420px"]);
  assert.deepEqual([what(), shown(), x.els.back.hidden, x.els.go.hidden], ["#9502", ["loading…"], true, true]);
  assert.equal(aTask.getAttribute("aria-expanded"), "true");
  assert.equal(document.activeElement, refp, "the overlay has the focus");
  assert.deepEqual(closed, ["explorer", "card"], "one popover at a time");
  await settle();
  assert.deepEqual(asked, ["api/task/9502", "api/message/9502"]);

  // A task: its number, state (in the Tasks card's colour), kind and priority; the title; owner,
  // assigner, age and last change; the summary; goal and done-criterion; the PR; its last three mails.
  assert.equal(what(), "task #9502");
  const body = x.els.body;
  assert.deepEqual(body.children[0].children.map(n => [n.className.trim(), n.textContent]),
    [["refp-id", "#9502"], ["refp-state green", "in progress"], ["", "task · high priority"]]);
  assert.deepEqual([body.children[1].className, body.children[1].textContent], ["refp-title", "Chat view: the file explorer is an overlay"]);
  assert.equal(body.children[2].textContent, "owner Venus.overlay · assigned by Venus · created 2.0h ago · changed 5m ago");
  assert.equal(flat(body.children[3]), "One popover at its opener; see src/dasteam/tui/web_page.html");
  assert.deepEqual(body.children[3].all().filter(n => n.className === "tchat-path").map(a => a.getAttribute("data-path")), ["src/dasteam/tui/web_page.html"]);
  assert.deepEqual(body.children[4].children.map(n => [n.className, flat(n)]),
    [["refp-label", "Goal"], ["refp-text", "The explorer opens where it was asked for"], ["refp-label", "Done when"], ["refp-text", "One green PR"]]);
  const pr = body.children[5].children[0];
  assert.deepEqual([pr.tag, pr.getAttribute("href"), pr.textContent, pr.getAttribute("target")], ["a", "https://github.com/wrwgs/dasteam/pull/517", "PR #517", "_blank"]);
  const rows = body.children[6].children;
  assert.deepEqual(rows.map(r => r.children.map(n => n.textContent)), [
    ["#123502", "Venus.overlay → Venus", "note", "mail 2", "30m"],
    ["#123503", "Venus → Venus.overlay", "note", "mail 3", "20m"],
    ["#123504", "Venus.overlay → Venus", "result", "mail 4", "10m"]]);
  // The glyph at the right goes to the Tasks card: the row there is shown and marked; the overlay closes.
  assert.deepEqual([x.els.go.hidden, x.els.go.title], [false, "Show in the Tasks card"]);
  const row = new Node("div");
  document.rows['#tasks [data-task="9502"]'] = row;
  x.els.go.click();
  assert.deepEqual([x.open, row.scrolled, row.classList.contains("refmark"), details.length], [false, 1, true, 0]);
  timers.pop()();
  assert.equal(row.classList.contains("refmark"), false);
  // A task that the card does not list opens in the card's detail popup.
  delete document.rows['#tasks [data-task="9502"]'];
  fire("click", aTask);
  await settle();
  x.els.go.click();
  assert.deepEqual(details, [["task", 9502]]);
  // With no Tasks card on the canvas there is no glyph.
  layoutHas = new Set(["messages"]);
  fire("click", aTask);
  await settle();
  assert.equal(x.els.go.hidden, true);
  layoutHas = new Set(["tasks", "messages"]);

  // A mail of the task's thread is itself a reference: it replaces what the overlay shows, at the same
  // place, and Back returns to the task.
  const place = [refp.style.left, refp.style.top];
  inside("click", x.els.body.children[6].children[2].children[0]);
  assert.deepEqual([shown(), x.els.back.hidden], [["loading…"], false]);
  await settle();
  assert.deepEqual([what(), x.stack.length, refp.style.left, refp.style.top], ["mail #123504", 2, ...place]);
  // A body over the chat's cap for a mail is cut, and says so.
  const cutNote = x.els.body.children.find(n => n.className === "refp-note");
  assert.equal(cutNote.textContent, `cut: the first ${CAP.toLocaleString("en-US")} of ${(CAP + 500).toLocaleString("en-US")} characters`);
  assert.equal(x.els.body.children.find(n => n.className === "tchat-text").textContent.length, CAP);
  assert.equal(document.activeElement, refp, "the focus stays in the overlay when its link is replaced");
  const before = asked.length;
  x.els.back.click();
  assert.deepEqual([what(), x.els.back.hidden, asked.length], ["task #9502", true, before], "Back shows the task again, and asks nothing");

  // Esc closes it and the reference has the focus again.
  const focused = aTask.focused || 0;
  let stopped = 0;
  inside("keydown", refp, { key: "Escape", stopPropagation() { stopped++; } });
  assert.deepEqual([x.open, refp.classList.contains("on"), refp.children.length, aTask.focused, document.activeElement === aTask, stopped, aTask.getAttribute("aria-expanded")],
    [false, false, 0, focused + 1, true, 1, "false"]);

  // Enter on a focused reference opens it too. Low on the page it opens above its reference.
  assert.equal(fire("keydown", aMail, { key: "Tab" }), false);
  assert.equal(x.open, false);
  assert.equal(fire("keydown", aMail, { key: "Enter" }), true);
  assert.deepEqual([x.open, refp.style.left, refp.style.top, refp.style.bottom, refp.classList.contains("flip")], [true, "500px", "", "64px", true]);
  await settle();
  // A mail: its number, kind and age; from → to and cc; the subject; the body with its own paths and
  // references as links; attachments by name and size; the task it belongs to.
  assert.equal(what(), "mail #123522");
  const mb = x.els.body.children;
  assert.deepEqual(mb[0].children.map(n => n.textContent), ["#123522", "result", "2m ago"]);
  assert.equal(flat(mb[1]), "Venus → Mars  cc Neptune");
  assert.deepEqual([mb[2].className, mb[2].textContent], ["refp-title", "PR 517 is green"]);
  assert.deepEqual(mb[3].all().filter(n => n.tag === "a").map(a => [a.className, a.textContent]),
    [["tchat-ref", "#9502"], ["tchat-path", "tests/test_multi_file_cards.py"], ["tchat-ref", "#123504"]]);
  assert.equal(flat(mb[4]), "run.log · 2048 B");
  assert.equal(mb[4].all().some(n => n.tag === "a"), false, "an attachment is named, not fetched");
  assert.deepEqual([flat(mb[5]), refsOf(mb[5]).map(a => a.getAttribute("data-ref"))], ["task #9502", ["9502"]]);
  assert.equal(x.els.go.title, "Show in the Messages card");
  // The task it belongs to replaces the mail; a path in the overlay opens the file and closes it.
  inside("click", refsOf(mb[5])[0]);
  await settle();
  assert.deepEqual([what(), x.stack.length], ["task #9502", 2]);
  x.els.back.click();
  inside("click", x.els.body.children[3].all().find(n => n.className === "tchat-path"));
  assert.deepEqual([opened, x.open, froms], [[["Mars", "tests/test_multi_file_cards.py", null]], false, [null]], "the overlay is gone: no opener");
  // A path in the transcript names its link as the opener, where a directory's explorer is anchored.
  T.termChatApply(c, { waiting: false, events: [{ kind: "user", text: "look in /w/sub/dir", ts: clock - 3 }] });
  const dirLink = c.chatLog.all().find(n => n.className === "tchat-path");
  fire("click", dirLink);
  assert.deepEqual([opened[1], froms[1] === dirLink], [["Mars", "/w/sub/dir", null], true]);

  // A mail of another team says whose it is.
  store.mails[123522] = { ...mail, topic: "verex", origin_topic: "verex" };
  fire("click", aMail);
  await settle();
  assert.equal(flat(x.els.body.children[1]), "Venus → Mars  cc Neptuneverex");
  store.mails[123522] = mail;

  // A press outside closes it, without moving the focus; one inside it or on its reference does not.
  const press = target => document.on.pointerdown({ target });
  press(x.els.body); press(aMail);
  assert.equal(x.open, true);
  const had = aMail.focused;
  press(c.chatInput);
  assert.deepEqual([x.open, aMail.focused], [false, had]);
  // Its own reference closes it again; another reference replaces it: there is one overlay.
  fire("click", aMail);
  fire("click", aMail);
  assert.equal(x.open, false);
  fire("click", aMail);
  fire("click", aTask);
  assert.deepEqual([x.open, x.anchor === aTask, aMail.getAttribute("aria-expanded"), refp.style.left], [true, true, "false", "300px"]);
  // A click that ends a selection of text opens nothing.
  T.termRefClose();
  window.getSelection = () => ({ isCollapsed: false, toString: () => "What about" });
  assert.equal(fire("click", aTask), false);
  assert.equal(x.open, false);
  delete window.getSelection;

  // Both a task and a mail have the number: the task, with one line that goes to the mail (and back).
  store.tasks[800800] = { ...task, id: 800800, title: "both", messages: [], pr: "", summary: "" };
  store.mails[800800] = { ...mail, id: 800800, subject: "also a mail", task_id: null };
  fire("click", aBoth);
  await settle();
  assert.deepEqual([what(), x.els.body.children[0].className, flat(x.els.body.children[0])], ["task #800800", "refp-also", "also mail #800800"]);
  inside("click", refsOf(x.els.body.children[0])[0]);
  await settle();
  assert.deepEqual([what(), flat(x.els.body.children[0]), x.els.back.hidden], ["mail #800800", "also task #800800", false]);
  assert.equal(x.els.body.children[3].textContent, "also a mail");

  // Neither, or none that this page may read (the server says 404 for both): one line.
  fire("click", aNone);
  await settle();
  assert.deepEqual([what(), shown(), x.els.body.children[0].className, x.els.go.hidden], ["#700", ["no task or mail #700 here"], "refp-note", true]);
  // A request that fails: the reason, as an error.
  T.termRefClose();
  down = 503;
  fire("click", aTask);
  await settle();
  assert.deepEqual([shown(), x.els.body.children[0].className, x.els.body.children[0].getAttribute("role")],
    [["store busy: database is locked"], "refp-note tnote bad", "alert"]);
  T.termRefClose();
  down = "gone";
  fire("click", aTask);
  await settle();
  assert.deepEqual(shown(), ["the dashboard does not answer"]);
  down = null;
  // It is asked again the next time: an answer is kept only while the overlay is open.
  T.termRefClose();
  fire("click", aTask);
  await settle();
  assert.equal(what(), "task #9502");

  // A transcript that is drawn again replaces the link: the overlay stays where it was opened. A
  // reference that was scrolled out of the page, or a card that was closed, closes it.
  aTask.isConnected = false;
  T.termRefPosition();
  assert.deepEqual([x.open, x.anchor, refp.style.left, refp.style.top], [true, null, "300px", "123px"]);
  T.termRefClose();
  delete aTask.isConnected;
  fire("click", aTask);
  aTask.rect = { left: 300, right: 340, top: -40, bottom: -22 };
  window.on.scroll({ target: c.chatLog });
  assert.equal(x.open, false);
  aTask.rect = { left: 300, right: 340, top: 100, bottom: 118 };
  fire("click", aTask);
  c.chatLog.isConnected = false;
  window.on.resize();
  assert.equal(x.open, false);
  delete c.chatLog.isConnected;

  // Its size: 420 px wide, up to 60% of the page's height and 480 px; a sheet on a narrow page.
  assert.deepEqual(T.termRefPlace({ left: 300, right: 340, top: 100, bottom: 118 }, 1280, 900),
    { sheet: false, left: 300, width: 420, flip: false, top: 122, bottom: null, maxHeight: 480 });
  assert.equal(T.termRefPlace({ left: 300, right: 340, top: 100, bottom: 118 }, 1280, 600).maxHeight, 360);
  assert.equal(T.termRefPlace({ left: 1200, right: 1240, top: 100, bottom: 118 }, 1280, 900).left, 1280 - 420 - 8);
  assert.deepEqual(T.termRefPlace({ left: 10, right: 30, top: 10, bottom: 30 }, 400, 800), { sheet: true });

  // Tab stays inside the overlay.
  fire("click", aTask);
  await settle();
  const stops = refp.querySelectorAll().filter(n => !n.closest());
  const last = stops[stops.length - 1];
  last.focus();
  let kept = 0;
  inside("keydown", last, { key: "Tab", preventDefault() { kept++; } });
  assert.deepEqual([kept, document.activeElement === stops[0]], [1, true]);
  T.termRefClose();

  // A mail row's opened body and its foot have the links too.
  T.termChatApply(c, { mail: [{ id: 123530, dir: "in", who: ["Venus"], from: "Venus", to: ["Mars"], kind: "note", subject: "s", body: "about #9502", ts: clock - 5, task: 9539, thread: 123522, state: "" }] });
  const mailRow = c.chatLog.all().find(n => n.className === "tchat-mail");
  assert.equal(refsOf(mailRow).map(a => a.textContent).join(), "#123522", "the foot's thread, before the body is opened");
  mailRow.children[0].click();
  assert.deepEqual(refsOf(mailRow).map(a => a.textContent), ["#9502", "#123522"]);
  console.log("all of it ran");
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "node is not installed")
class TestChatRefsJS(unittest.TestCase):
    def test_references_and_their_overlay(self) -> None:
        inputs = json.dumps({cli: dict(adapter.input) for cli, adapter in CHAT_ADAPTERS.items()})
        proc = subprocess.run(["node", "-e", REFS_JS, str(PAGE), inputs, str(CHAT_MAIL_BODY_MAX)],
                              capture_output=True, text=True, timeout=15)
        self.assertEqual(proc.returncode, 0, f"stderr:\n{proc.stderr}\nstdout:\n{proc.stdout}")
        self.assertEqual(proc.stdout.strip(), "all of it ran")


class TestChatRefsPage(unittest.TestCase):
    def test_the_overlay_is_the_explorers_popover(self) -> None:
        html = PAGE.read_text(encoding="utf-8")
        self.assertIn('<div id="refp" role="dialog" aria-label="Task or mail"></div>', html)
        css = html[html.index("<style>"):html.index("</style>")]
        # One rule places both popovers, on one layer; the overlay is 420 px wide, up to 60vh and 480 px.
        self.assertRegex(css, r"#refp, #fexp \{ position: fixed; z-index: 6;")
        self.assertIn("#refp { width: min(420px, calc(100vw - 16px)); max-height: min(60vh, 480px); }", css)
        self.assertIn("@media (prefers-reduced-motion: reduce) { #refp.on { animation: none; } }", css)
        # The page cuts a mail's body where the bridge cuts a mail row's.
        self.assertEqual(int(re.search(r"const REF_BODY_MAX = (\d+);", html).group(1)), CHAT_MAIL_BODY_MAX)
        # The overlay reads what the cards' popup reads, and nothing else.
        script = html[html.index("// The reference overlay (docs/dashboard.md"):html.index("function termChatSafeMarkdown(")]
        self.assertEqual(re.findall(r"fetch\(([^)]*)\)", script), ["`api/${kind}/${id}`"])


if __name__ == "__main__":
    unittest.main()
