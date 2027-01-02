# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The terminals of the managed teams shown (each in the all-teams view, by team and member): the
Team roster is a navigator, whose managed members' entries
open their terminal cards (none holds a terminal); the roster is keyed, so a snapshot leaves its
nodes where they are; the open terminal cards are saved by team and member; a card's link that
closes or falls silent reattaches by itself; a terminal's selection
copies with Cmd-C (Ctrl-Shift-C) whatever has the focus; a terminal takes the page's light or dark
colours and follows a change."""

from __future__ import annotations

import re
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

# The roster of a managed team on a minimal DOM: `render(snapshot)`, the team's member items
# (`items()`) and their names (`names()`, a managed member's prefixed `T:`); the terminal cards'
# attaching (`attached`) and the page's renders (`renders`) recorded.
ROSTER = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
const line = name => pick(new RegExp("^function " + name + "\\(.*$", "m"));  // a function on one line
// A minimal DOM that records every move of a node that already has a parent.
const moved = [];
class Node {
  constructor(tag) { this.tag = tag; this.children = []; this.parentNode = null; this.hidden = false; this.textContent = ""; this.on = {}; this.views = 0; }
  get firstElementChild() { return this.children[0] || null; }
  detach() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); moved.push(this); } }
  append(...kids) { for (const k of kids) { k.detach(); k.parentNode = this; this.children.push(k); } }
  insertBefore(k, ref) { k.detach(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
  addEventListener(kind, f) { this.on[kind] = f; }
  setAttribute(k, v) { (this.attrs ||= {})[k] = v; }
  replaceChildren(...kids) { for (const k of this.children) k.parentNode = null; this.children = []; this.append(...kids); }
  scrollIntoView() { this.views++; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
  get classList() {
    const n = this, has = k => n.className.split(" ").includes(k);
    return { contains: has, add: k => { if (!has(k)) n.className = (n.className + " " + k).trim(); },
             remove: k => { n.className = n.className.split(" ").filter(x => x && x !== k).join(" "); },
             toggle: (k, force) => { const on = force !== undefined ? Boolean(force) : !has(k); if (on) { if (!has(k)) n.className = (n.className + " " + k).trim(); } else { n.className = n.className.split(" ").filter(x => x && x !== k).join(" "); } return on; } };
  }
}
const ids = { roster: new Node("div"), addbody: new Node("div"), termaddbtn: new Node("button") };
const document = { getElementById: id => ids[id] || (ids[id] = new Node("x")), activeElement: null, documentElement: { clientWidth: 1600 } };
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); attrs = attrs || {};
  n.className = attrs.class || ""; n.textContent = attrs.text || ""; n.title = attrs.title || ""; n.label = attrs["aria-label"] || "";
  if (attrs.card) { n.cardKey = attrs.card[0]; n.cardNodes = attrs.card[1]; }
  for (const [k, v] of Object.entries(attrs)) if (k.startsWith("on")) n.on[k.slice(2)] = v;
  n.append(...kids.flat().filter(k => k != null && typeof k === "object"));
  n.textContent += kids.flat().filter(k => typeof k === "string").join(""); return n;
};
let activePopup = null; const setPopup = k => { activePopup = k; };
const ui = { topic: "t", openKids: new Set(), openAsleep: new Set(), foldedTeams: new Set() };
const texts = {}, setText = (id, t) => { texts[id] = t; };
const shortModel = x => x, age = x => String(x), toggleKids = () => {}, toggleAsleep = () => {};
const toggleTeam = t => { if (!ui.foldedTeams.delete(t)) ui.foldedTeams.add(t); };  // the page's is tested below
const isTouch = false, kv = rows => el("dl", {}, rows.filter(r => r && r[1] != null && r[1] !== "").map(r => el("dd", { text: r[0] + " " + (r[1].textContent ?? r[1]) })));
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
const layoutHas = new Set(["team", "queue", "prs", "messages", "tasks", "alerts"]);
const controls = [], termControl = (c, action, b) => controls.push([c.name, action, b === c.rowStart]);
const attached = [], termAttach = c => { c.open = true; attached.push(c.name); };
let renders = 0; const render = () => { renders++; };
const speechMic = () => new Node("button"), speechCancel = () => {};  // the speech input is tested in test_speech_input.py
const openDir = () => {}, addCard = (team) => ({ team, box: new Node("add") });  // as the page's: its team and its form
const addSync = (a, team) => { a.team = team; };  // as the page's: the form follows each snapshot of its team
eval(["inTopic", "rosterInTopic", "term", "rosterView", "TERM_CONTROLS", "CARD_MIN", "cardMin", "cardOwn", "LAYOUT_COL_W", "LAYOUT_DEFAULT", "LAYOUT_PLACED", "CARD_PALETTE", "termId", "layoutCopy", "layoutKey", "layoutState",
       "MACHINE_HOMES_KEY"]
       .map(name => pick(new RegExp("^const " + name + " = .*$", "m"))).join("\n") + "\n"
     + ["valueToken", "nameToken", "layoutOrder", "setChildren", "memberAsleep", "sessionText", "memberState", "memberCliText", "memberFreeChip", "memberStatusText", "memberStatus", "memberPhrase", "limitClass", "limitName", "limitText", "limitTop", "limitFigure", "limitMark", "tokenText", "contextText", "memberDotClass", "memberDot", "memberName", "memberSeen", "memberOpen", "memberAllow", "offersText", "offersSet", "memberUnder", "memberLineText", "termHeaderLine", "termDot", "memberParts", "memberStateWords", "memberFreeText", "memberHover", "memberRowAttrs", "memberEntry", "managedEntry",
        "renderRoster", "cardGlyph", "termChatIcon", "termChatSetIcon", "termChatCaps", "termChatPrimaryMode", "termChatComposerSync", "speechShow", "termChatMount", "termCard", "termShow", "termClose", "termClearHeldCopy", "termWheelDetach", "termWheelSync", "termDetach", "termDrop", "addMemberIcon", "addCardPlace", "addCardPosition", "addOpen", "addShow", "termSync", "layoutTidy", "layoutIds", "layoutDefault", "layoutOpen", "layoutForget",
        "layoutRec", "layoutStore", "layoutApply", "layoutView", "layoutRead", "stateDot", "shellTitle", "shellCard", "teamNeeds", "teamShells", "shellGone", "machineHome", "machineHomeKeep", "layoutFind", "layoutHide", "layoutShow", "layoutOnPage", "layoutReconcile",
        "layoutSizeCard", "layoutMove", "layoutLoad"].map(fn).join("\n") + "\n" + line("termNote")
     + "\n" + ["shellOpen", "shellClose"].map(name => pick(new RegExp("^async function " + name + "\\(.*?^}", "ms"))).join("\n")
     + "\nglobalThis.T = { term, renderRoster, termSync, layoutRec, layoutState };");
const row = (agent, extra) => ({ agent, agent_key: agent.toLowerCase(), role: "developer", state: "listening", cli: "claude",
                                 topics: ["t"], age_s: 5, ...extra });
const member = name => ({ name, cli: "claude", role: "developer", state_known: true, session: { running: true, activity: 1 } });
const snap = (roster, members) => ({ token: "k", t: 10, roster, managed: [{ topic: "t", host: "h", online: true, members }] });
const show = s => { T.termSync(s); T.renderRoster(s); };
const items = () => ids.roster.firstElementChild.children[0].children[1].children.filter(li => li.children[0].className !== "tshells");  // the team's member items
const entry = li => li.children[0];
const nameOf = li => (entry(li).className.includes("tmember") ? "T:" : "") + (entry(li).children[0].children[0].children[0] || entry(li).children[0].children[0]).textContent;  // a row: name with its dot, role, model, level, last seen
const names = () => items().map(nameOf);
const item = name => items().find(li => nameOf(li) === name);
const texts_ = n => n.all().map(x => x.textContent).filter(Boolean);
"""

# The Mac editing keys of one terminal, with the exact bytes each must send.
TERMINAL_KEYS = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
eval(pick(/^const TERM_KEYS = \{.*?^\};/ms).replace("const ", "var ") + "\n" + fn("termKey"));
const key = (k, mods) => ({ type: "keydown", key: k, metaKey: false, ctrlKey: false, altKey: false, shiftKey: false,
                            prevented: 0, preventDefault() { this.prevented++; }, ...mods });
const cases = [
  [key("Enter", { metaKey: true }), [["input", "\n", true]]],
  [key("Enter", { shiftKey: true }), [["input", "\n", true]]],
  [key("ArrowLeft", { metaKey: true }), [["input", "\x01", true]]],
  [key("ArrowRight", { metaKey: true }), [["input", "\x05", true]]],
  [key("Backspace", { metaKey: true }), [["input", "\x15", true]]],
  [key("ArrowLeft", { altKey: true }), [["input", "\x1bb", true]]],
  [key("ArrowRight", { altKey: true }), [["input", "\x1bf", true]]],
  [key("Backspace", { altKey: true }), [["input", "\x1b\x7f", true]]],
  [key("Delete", { altKey: true }), [["input", "\x1bd", true]]],
  [key("k", { metaKey: true }), [["input", "\x0c", true]]],
];
const card = () => { const calls = []; return { calls, c: { xt: {
  input: (bytes, user) => calls.push(["input", bytes, user]), clear: () => calls.push(["clear"]),
  selectAll: () => calls.push(["selectAll"]), scrollToTop: () => calls.push(["scrollToTop"]),
  scrollToBottom: () => calls.push(["scrollToBottom"]),
} } }; };
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestTerminalCardsPage(unittest.TestCase):
    def test_the_roster_is_a_navigator(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// The managed team's members are its entries with their session state and terminal mark; a plain
// roster entry stays a plain entry; a managed member that is not on the roster (never joined) has one
// too, after the others. No entry holds a terminal.
const roster = [row("Ada"), row("Plain"), row("Ada.sub", { parent: "ada" })];
const s = snap(roster, [member("Ada"), member("Zed")]);
show(s);
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Zed"]);
assert.equal(texts.rcount, "4");
assert.equal(ids.termaddbtn.hidden, false);
const ada = T.term.cards.get("term:t/ada");
// A row is its name with the dot, `role · model`, and at the right end last seen and the button of its
// terminal card: the session's state is in its accessible name and its hover card, and the row has no tooltip.
assert.deepEqual(entry(item("T:Ada")).children[0].children.map(n => n.className), ["mname", "mphrase", "mend"]);
const openBtn = name => entry(item(name)).children[0].children[2].children.at(-1);
// The button: always there for a member with a terminal, outlined; an empty cell for one without.
assert.deepEqual([openBtn("T:Ada").tag, openBtn("T:Ada").className, openBtn("T:Ada").title, openBtn("T:Ada").label],
  ["button", "mopen topen", "Open terminal card", "Open terminal card: Ada"]);
// Before last seen, beside the free slots: the button of its sub-agent allowance, for a managed member only.
const allowBtn = name => entry(item(name)).children[0].children[2].children.filter(n => n.className === "mallow");
assert.deepEqual([allowBtn("T:Ada").length, allowBtn("T:Ada")[0].title, allowBtn("Plain").length], [1, "Sub-agent allowance: not set", 0]);
assert.deepEqual([openBtn("Plain").tag, openBtn("Plain").className, openBtn("Plain").children.length], ["span", "mopen", 0]);
assert.equal(entry(item("T:Ada")).title, "");
assert.equal(entry(item("T:Ada")).cardKey, "member:term:t/ada");
assert.ok(texts_(el("div", {}, entry(item("T:Ada")).cardNodes())).includes("session running"));
assert.deepEqual(texts_(entry(item("T:Ada")).children[0].children[1]), ["developer"]);
assert.ok(entry(item("T:Ada")).label.includes("session running"));
assert.ok(!entry(item("T:Ada")).className.includes("is-open"));
assert.ok(texts_(entry(item("T:Zed"))).includes("not joined"));
for (const c of T.term.cards.values()) assert.equal(c.box.parentNode, null);  // the cards are not in the roster
assert.ok(!ids.roster.all().some(n => n.tag === "section" || n.className === "tterm"));
// The sub-agent stays folded under its parent, with no terminal card of its own.
assert.equal(item("T:Ada").children.length, 1);
assert.equal(T.term.cards.has("term:t/ada.sub"), false);

// A click on a managed member's entry opens its terminal card: attached, open in this browser's
// record, the page laid out again, the card brought into view.
entry(item("T:Ada")).on.click();
assert.deepEqual([attached, T.layoutRec().open, renders, ada.box.views], [["Ada"], ["term:t/ada"], 1, 1]);
show(s);
assert.ok(entry(item("T:Ada")).className.includes("is-open"));
// Open: the button is marked (.on), and its click brings the card into view without the row's click.
assert.deepEqual([openBtn("T:Ada").className, openBtn("T:Ada").title], ["mopen topen on", "Show terminal card"]);
let stopped = 0;
openBtn("T:Ada").on.click({ stopPropagation() { stopped++; } });
assert.deepEqual([attached, ada.box.views, stopped], [["Ada"], 2, 1]);
// The keyboard: Enter on the focused row does what a click does; a key in one of its buttons is the button's.
const rowEl = entry(item("T:Ada"));
let prevented = 0;
rowEl.on.keydown({ key: "Enter", target: rowEl, currentTarget: rowEl, preventDefault() { prevented++; } });
rowEl.on.keydown({ key: "Enter", target: openBtn("T:Ada"), currentTarget: rowEl, preventDefault() { prevented++; } });
assert.deepEqual([ada.box.views, prevented], [3, 1]);
// Open, a click brings it into view and gives it the keys; it does not attach again.
let focused = 0; ada.xt = { focus: () => focused++ };
entry(item("T:Ada")).on.click();
assert.deepEqual([attached, ada.box.views, focused], [["Ada"], 4, 1]);
ada.xt = null;
// A click on another entry does nothing: it has no handler.
assert.equal(entry(item("Plain")).on.click, undefined);

// Re-renders keep the roster's nodes where they are.
const kept = item("T:Ada"), tree = ids.roster.firstElementChild;
moved.length = 0;
show(snap(roster.map(r => ({ ...r, age_s: 9 })), [member("Ada"), member("Zed")]));
assert.equal(item("T:Ada"), kept);
assert.equal(ids.roster.firstElementChild, tree);
assert.ok(!moved.includes(kept) && !moved.includes(tree));

// Another team: the cards are detached and go, the roster's entries are plain; this browser keeps
// the card open, by team and member, and it opens again when the team is shown again.
show({ ...s, managed: [] });
assert.deepEqual([ada.open, T.term.cards.size, names()], [false, 0, ["Ada", "Plain"]]);
assert.deepEqual(T.layoutRec().open, ["term:t/ada"]);
assert.equal(ids.termaddbtn.hidden, true);
show(s);
const again = T.term.cards.get("term:t/ada");
assert.notEqual(again, ada);
assert.deepEqual([attached, again.open], [["Ada", "Ada"], true]);
// Its x closes it: detached, no longer open in the record.
again.ws = { close() { this.closed = true; } }; const ws = again.ws;
T.term.cards.get("term:t/ada").box.all().find(n => n.className === "x").on.click();
assert.deepEqual([again.open, again.ws, ws.closed, T.layoutRec().open], [false, null, true, []]);
// A member removed from the team takes its card, and what this browser saved of it, with it.
entry(item("T:Zed")).on.click();
assert.deepEqual(T.layoutRec().open, ["term:t/zed"]);
show(snap(roster, [member("Ada")]));
assert.deepEqual([T.term.cards.has("term:t/zed"), T.layoutRec().open], [false, []]);
""", str(PAGE)], check=True)

    def test_remote_execution_host_in_the_roster_and_card(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
show(snap([row("Ada")], [{ ...member("Ada"), host: "box" }]));
const remote = T.term.cards.get("term:t/ada");
assert.ok(entry(item("T:Ada")).label.includes("on box"));  // the row has no room for it: its accessible name and hover card do
assert.ok(texts_(el("div", {}, entry(item("T:Ada")).cardNodes())).includes("runs on box"));
assert.ok(texts_(remote.box.children[0]).includes("on box"));
show(snap([row("Ada")], [member("Ada")]));
const local = T.term.cards.get("term:t/ada");
assert.ok(!/ on /.test(entry(item("T:Ada")).label));
assert.ok(!texts_(local.box.children[0]).some(t => /^on /.test(t)));
""", str(PAGE)], check=True)

    def test_the_all_teams_view_has_every_managed_teams_cards(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// Two managed teams with a member of the same name: Ada of t is on the roster, Ada of u never joined.
const two = { token: "k", t: 10, roster: [row("Ada"), row("Plain")],
              managed: [{ topic: "t", host: "h", online: true, members: [member("Ada")] },
                        { topic: "u", host: "g", online: true, members: [member("Ada")] }] };
const teamNodes = () => ids.roster.firstElementChild.children;
const teamOf = i => [teamNodes()[i].children[0].children[0].children[1].textContent, teamNodes()[i].children[1].children.map(nameOf)];
const header = c => c.box.children[0];
// All teams: a card per member of each managed team, by team and member, each with its team in its
// header; each team's roster entry leads to its own card. Only the host label needs one team.
ui.topic = null;
show(two);
const t = T.term.cards.get("term:t/ada"), u = T.term.cards.get("term:u/ada");
assert.ok(t && u && t !== u);
assert.deepEqual([t.id, t.topic, u.id, u.topic, T.term.cards.size], ["term:t/ada", "t", "term:u/ada", "u", 2]);
assert.deepEqual([teamOf(0), teamOf(1)], [["t", ["T:Ada", "Plain"]], ["u", ["T:Ada"]]]);
// The header: name, status dot (the state is its tooltip, there is no state word), role, CLI, then the team.
assert.deepEqual([texts_(header(t)), texts_(header(u))].map(x => x.filter(w => ["Ada", "developer", "claude", "t", "u", "running"].includes(w))),
  [["Ada", "developer", "claude", "t"], ["Ada", "developer", "claude", "u"]]);
assert.ok(header(t).all().some(n => n.className.startsWith("state ") && n.title.includes("running")));
assert.deepEqual(header(t).children.slice(0, 4).map(n => n.className.split(" ")[0]), ["tname", "tdot", "trole", "tcli"]);
assert.deepEqual([ids.termaddbtn.hidden, texts.termhost], [true, ""]);
// All teams: each managed team's title carries its own Add member button.
assert.deepEqual(teamNodes().map(n => n.children[0].children.filter(c => c.className === "taddbtn").map(b => b.label)),
  [["Add member to t"], ["Add member to u"]]);
// Ada of u never joined: her entry does not show the state of Ada of t, who did.
assert.ok(texts_(entry(teamNodes()[1].children[1].children[0])).includes("not joined"));
assert.ok(!texts_(entry(teamNodes()[0].children[1].children[0])).includes("not joined"));
entry(teamNodes()[1].children[1].children[0]).on.click();
assert.deepEqual([u.open, t.open, T.layoutRec().open], [true, false, ["term:u/ada"]]);
entry(teamNodes()[0].children[1].children[0]).on.click();
assert.deepEqual([t.open, T.layoutRec().open], [true, ["term:u/ada", "term:t/ada"]]);
// Re-renders keep each entry's node.
const kept = [0, 1].map(i => teamNodes()[i].children[1].children[0]);
show(two);
assert.deepEqual([0, 1].map(i => teamNodes()[i].children[1].children[0]), kept);
// A team selected: its own cards only; the other team's detach and go. The team's view has its own
// arrangement: Ada of t, opened in the all-teams view, is not open in t's (docs/dashboard.md, "Saved
// state"); opened there, she is. Her card has no team in its header; Add member and the host are the team's.
ui.topic = "t";
show(two);
assert.deepEqual([[...T.term.cards.keys()], T.term.cards.get("term:t/ada") === t, t.open, u.open, T.layoutRec().open], [["term:t/ada"], true, false, false, []]);
entry(teamNodes()[0].children[1].children[0]).on.click();
assert.deepEqual([t.open, T.layoutRec().open], [true, ["term:t/ada"]]);
assert.deepEqual([teamNodes().length, teamOf(0)], [1, ["t", ["T:Ada", "Plain"]]]);
assert.deepEqual([texts_(header(t)).slice(0, 2), texts_(header(t)).includes("t"), ids.termaddbtn.hidden, texts.termhost], [["Ada", "developer"], false, false, "on h"]);
// Filtered to one team: no Add member button on the team title row (the header button is shown instead).
assert.equal(teamNodes()[0].children[0].children.filter(c => c.className === "taddbtn").length, 0);
// Back to all teams: t's card stays, u's comes back and opens again (this browser kept it open).
ui.topic = null;
show(two);
const u2 = T.term.cards.get("term:u/ada");
assert.deepEqual([T.term.cards.get("term:t/ada") === t, u2 !== u, u2.open, [ids.termaddbtn.hidden, texts.termhost]], [true, true, true, [true, ""]]);
// The other team selected: t's card detaches, u's stays, closed in u's view, which has none open.
ui.topic = "u";
show(two);
assert.deepEqual([[...T.term.cards.keys()], t.open, T.term.cards.get("term:u/ada") === u2, u2.open, texts.termhost], [["term:u/ada"], false, true, false, "on g"]);
// A member removed from one team takes only its own card and saved state with it.
ui.topic = null;
show({ ...two, managed: [two.managed[0], { ...two.managed[1], members: [] }] });
assert.deepEqual([[...T.term.cards.keys()], T.layoutRec().open], [["term:t/ada"], ["term:t/ada"]]);
// Without the token, no team is managed on the page.
show({ ...two, token: null });
assert.deepEqual([T.term.cards.size, teamOf(0)], [0, ["t", ["Ada", "Plain"]]]);
""", str(PAGE)], check=True)

    def test_asleep_members_fold_at_the_end_of_their_team(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// Bob's CLI exited and Cy has no session: asleep, dimmed, folded after the others. Dee's host is
// offline: not known to be asleep. A plain roster entry never folds.
const asleep = (name, session) => ({ name, cli: "claude", role: "developer", state_known: true, session });
const members = bob => [member("Ada"), bob, asleep("Cy", null), { ...member("Dee"), state_known: false }];
const exited = asleep("Bob", { running: false, exit_status: 0, activity: 1 });
const roster = [row("Ada"), row("Bob"), row("Plain")];
show(snap(roster, members(exited)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▸ 2 asleep"]);
assert.equal(texts.rcount, "5");
// Opened, the asleep entries follow the toggle, dimmed, each with its Start, which starts the member.
ui.openAsleep.add("t");
show(snap(roster, members(exited)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▾ 2 asleep", "T:Bob", "T:Cy"]);
const bob = T.term.cards.get("term:t/bob");
assert.ok(entry(item("T:Bob")).className.split(" ").includes("asleep"));
assert.ok(!entry(item("T:Ada")).className.split(" ").includes("asleep"));
assert.ok(!entry(item("T:Dee")).className.split(" ").includes("asleep"));
assert.ok(entry(item("T:Bob")).all().includes(bob.rowStart));
assert.ok(entry(item("T:Bob")).label.includes("session exited (0)"));
// It is one line, Start and Remove at its right end.
assert.deepEqual(entry(item("T:Bob")).children.map(n => n.className), ["line", "tnote"]);
assert.deepEqual(entry(item("T:Bob")).children[0].children[2].children.slice(0, 2), [bob.rowStart, bob.rowRemove]);
assert.ok(!entry(item("T:Ada")).all().some(n => n.className === "tstart"));
bob.rowStart.on.click({ stopPropagation() {} });
assert.deepEqual(controls, [["Bob", "start", true]]);
// Its CLI runs again: out of the fold, in team order.
show(snap(roster, members({ ...member("Bob") })));
assert.deepEqual(names(), ["T:Ada", "T:Bob", "Plain", "T:Dee", "▾ 1 asleep", "T:Cy"]);
ui.openAsleep.delete("t");
show(snap(roster, members({ ...member("Bob") })));
assert.deepEqual(names(), ["T:Ada", "T:Bob", "Plain", "T:Dee", "▸ 1 asleep"]);
""", str(PAGE)], check=True)

    def test_the_open_asleep_folds_are_kept_in_this_browser(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
let renders = 0; const render = () => { renders++; };
const snap = { managed: [{ topic: "t" }, { topic: "u" }] };
const ui = { openAsleep: new Set(["gone"]) };
eval(pick(/^function toggleAsleep\(topic\) \{.*?^\}/ms));
toggleAsleep("t");
assert.deepEqual(JSON.parse(stored["dasteam-roster-asleep"]), ["t"]);  // a team no longer managed is dropped
toggleAsleep("u"); toggleAsleep("t");
assert.deepEqual(JSON.parse(stored["dasteam-roster-asleep"]), ["u"]);
assert.equal(renders, 3);
// A page load reads them back.
const line = pick(/^try \{ ui\.openAsleep = .*$/m);
ui.openAsleep = new Set(); eval(line);
assert.deepEqual([...ui.openAsleep], ["u"]);
""", str(PAGE)], check=True)

    def test_a_team_folds_to_its_heading(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// Two teams, one with an asleep member, a shell, a member that is down with a sub-agent down too.
ui.topic = null;
const bob = { name: "Bob", cli: "claude", role: "developer", state_known: true, session: { running: false, exit_status: 0, activity: 1 } };
const s = age_s => ({ token: "k", t: 10,
  roster: [row("Ada", { age_s, free_levels: { 6: 2 } }), row("Bob"), row("Cy", { down_text: "usage limit" }), row("Cy.x", { parent: "cy", down_text: "usage limit" }), row("Zed", { topics: ["u"] })],
  managed: [{ topic: "t", host: "h", online: true, members: [member("Ada"), bob], shells: [{ name: "shell-1", number: 1, session: { running: true, pid: 9 } }] }] });
const team = i => ids.roster.firstElementChild.children[i], head = i => team(i).children[0], btn = i => head(i).children[0];
const heads = i => head(i).children.map(n => n.className);
show(s(5));
// Open: the arrow and the name are one button; no sign, as the rows show who is down.
assert.deepEqual([btn(0).tag, btn(0).children.map(n => n.textContent), btn(0).attrs["aria-expanded"], heads(0)],
  ["button", ["▾", "t"], "true", ["tfold", "tcount", "mfree", "taddbtn"]]);
assert.equal(team(0).children.length, 2);
const ada = T.term.cards.get("term:t/ada"), kept = btn(0), rowsBefore = names();
entry(item("T:Ada")).on.click();
ada.chatInput = { value: "a draft" };
// Folded: the heading alone, with its counts and what needs a look; the other team is as it was.
kept.on.click(); show(s(6));
assert.deepEqual([team(0).children.length, btn(0).children[0].textContent, btn(0).attrs["aria-expanded"], heads(0)], [1, "▸", "false", ["tfold", "tneeds", "tcount", "mfree", "taddbtn"]]);
assert.equal(head(0).children[2].textContent, "3 members");
assert.deepEqual(head(0).children[1].children.map(n => [n.className, n.textContent, n.title]), [["state is-down", "2", "2 down"]]);
assert.deepEqual([team(1).children.length, heads(1)], [2, ["tfold", "tcount"]]);
assert.equal(texts.rcount, "5");
// A live update keeps the fold and the button's node; a member that waits for an answer is counted.
ada.chatWaiting = true; show(s(7));
assert.ok(btn(0) === kept && team(0).children.length === 1);
assert.deepEqual(head(0).children[1].children.map(n => [n.className, n.textContent]), [["state is-down", "2"], ["state is-needs", "1"]]);
// The terminal cards are not the fold's: the same card, open, its composer untouched.
assert.ok(T.term.cards.get("term:t/ada") === ada && ada.open);
assert.equal(ada.chatInput.value, "a draft");
// Open again: every row is back, the shells too.
ada.chatWaiting = false; kept.on.click(); show(s(8));
assert.deepEqual([names(), heads(0), btn(0) === kept], [rowsBefore, ["tfold", "tcount", "mfree", "taddbtn"], true]);
assert.equal(team(0).children[1].children.at(-1).children[0].className, "tshells");
""", str(PAGE)], check=True)

    def test_the_folded_teams_are_kept_in_this_browser(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
let renders = 0; const render = () => { renders++; };
const snap = { roster: [{ topics: ["t"] }, { topics: [] }], managed: [{ topic: "u" }] };
const ui = { foldedTeams: new Set(["gone"]) };
eval(pick(/^function toggleTeam\(topic\) \{.*?^\}/ms));
const kept = () => JSON.parse(stored["dasteam-roster-folded"]);
toggleTeam("t");
assert.deepEqual(kept(), ["t"]);  // a team that is gone is dropped
toggleTeam("u"); toggleTeam("");
assert.deepEqual(kept(), ["t", "u", ""]);
toggleTeam("t");
assert.deepEqual([kept(), renders], [["u", ""], 4]);
// A page load reads them back; an unreadable value leaves every team open.
const line = pick(/^try \{ ui\.foldedTeams = .*$/m);
ui.foldedTeams = new Set(); eval(line);
assert.deepEqual([...ui.foldedTeams], ["u", ""]);
stored["dasteam-roster-folded"] = "{"; ui.foldedTeams = new Set(); eval(line);
assert.equal(ui.foldedTeams.size, 0);
// A fold redraws the roster: it is part of what the roster's section compares.
assert.match(pick(/^  section\("roster", .*$/m), /ui\.foldedTeams/);
""", str(PAGE)], check=True)

    def test_reset_asks_for_a_confirm_and_starts_a_new_conversation(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const timers = [], setTimeout = f => timers.push(f);
const posted = [], notes = [];
let reply = {};
const termPost = async (path, body) => { posted.push([path, body]); return reply; };
const termNote = (c, text, bad) => notes.push([text, Boolean(bad)]);
class Button {
  constructor(text) { this.textContent = text; this.disabled = false; const on = new Set();
                      this.classList = { add: k => on.add(k), remove: k => on.delete(k), contains: k => on.has(k) }; }
}
eval(pick(/^const TERM_CONTROLS = .*$/m).replace("const", "var") + "\n"
     + ["termControlBody", "termControlDone", "termControl"].map(n => pick(new RegExp("^async function " + n + "\\(.*?^}|^function " + n + "\\(.*?^}", "ms"))).join("\n"));
(async () => {
// A terminal card's buttons: Start, Stop, Restart and Reset, Reset with a tooltip saying what it does.
assert.deepEqual(Object.keys(TERM_CONTROLS), ["start", "stop", "restart", "reset", "remove"]);
assert.match(TERM_CONTROLS.reset, /reset prompt/);
const c = { topic: "t", name: "Ada", busy: false, rowStart: new Button("Start"), buttons: {} };
for (const a of Object.keys(TERM_CONTROLS)) c.buttons[a] = new Button(a[0].toUpperCase() + a.slice(1));
// The first click asks for a confirm, as Stop and Restart do; unconfirmed, the button comes back.
await termControl(c, "reset");
assert.deepEqual([posted, c.buttons.reset.textContent, c.buttons.reset.classList.contains("armed")], [[], "confirm reset", true]);
timers.pop()();
assert.deepEqual([c.buttons.reset.textContent, c.buttons.reset.classList.contains("armed")], ["Reset", false]);
// Confirmed: a reset, never fresh (a reset is a new conversation with the reset prompt), and the card says so.
reply = { name: "Ada", started: true };
await termControl(c, "reset");
await termControl(c, "reset");
assert.deepEqual(posted, [["term/t/Ada/control", { action: "reset" }]]);
assert.equal("fresh" in posted[0][1], false);
assert.deepEqual(notes.slice(-2), [["reset…", false], ["started (reset: a new conversation with the reset prompt)", false]]);
assert.deepEqual([c.buttons.reset.textContent, c.busy, [...Object.values(c.buttons), c.rowStart].some(b => b.disabled)], ["Reset", false, false]);
// Start and Restart resume without sending fresh.
posted.length = 0;
await termControl(c, "start");
assert.deepEqual(posted, [["term/t/Ada/control", { action: "start" }]]);
assert.equal("fresh" in posted[0][1], false);
assert.deepEqual([termControlBody("stop"), termControlBody("restart")], [{ action: "stop" }, { action: "restart" }]);
assert.deepEqual([termControlDone("restart", {}), termControlDone("stop", { stopped: false, why: "not running" })],
                 ["started (resuming)", "not running"]);
// Removal confirms the member's name, uses the same control route as Start, and carries no force or fresh option.
posted.length = 0; reply = { name: "Ada" };
await termControl(c, "remove", c.buttons.remove);
assert.deepEqual([posted, c.buttons.remove.textContent, c.buttons.remove.classList.contains("armed")], [[], "confirm remove Ada", true]);
timers.pop()();
assert.deepEqual([c.buttons.remove.textContent, c.buttons.remove.classList.contains("armed")], ["Remove", false]);
await termControl(c, "remove", c.buttons.remove);
await termControl(c, "remove", c.buttons.remove);
assert.deepEqual(posted, [["term/t/Ada/control", { action: "remove" }]]);
assert.equal("force" in posted[0][1], false);
assert.equal("fresh" in posted[0][1], false);
assert.equal(termControlDone("remove", reply), "removed Ada");
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_plain_shells_are_cards_beside_the_members(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
const timers = [], setTimeout = f => timers.push(f);
globalThis.requestAnimationFrame = f => f();  // the page brings a new shell into view after its placement
const posted = []; let reply = null; const termPost = async (path, body) => { posted.push([path, body]); return reply; };
(async () => {
const shell = n => ({ name: `shell-${n}`, number: n, session: { running: true, pid: 9 } });
const team = (topic, shells, extra) => ({ topic, host: "h", online: true, members: [member("Ada")], shells, ...extra });
const at = (...ts) => ({ token: "k", t: 10, roster: [row("Ada")], managed: ts });
const teamNode = i => ids.roster.firstElementChild.children[i];  // a team node: heading line, and the list of its members, whose last item is the shells if any
const shellsOf = i => { const last = teamNode(i).children[1].children.at(-1); return last && last.children[0].className === "tshells" ? last.children[0] : null; };
const head = i => teamNode(i).children[0];  // the heading line: the team's name, the button that folds it, and its counts
const glyphs = n => n.children.map(x => x.tag);
// A team's shells: a card each, open while they run (attached in every browser, in the saved
// record), by team and `_shell-<N>` (no member's key starts with "_"); not roster entries: a line of
// their own after the members. A card is its machine's terminal: named after the team's host (a
// further shell there with its number), with the machine's dot. The team's heading line has no button for one:
// a terminal opens from its machine's button in the palette (test_card_palette.py).
show(at(team("t", [shell(1), shell(2)])));
const s1 = T.term.cards.get("term:t/_shell-1"), s2 = T.term.cards.get("term:t/_shell-2");
assert.deepEqual([s1.shell, s1.name, s1.machine, s1.path, s2.name, s2.path], [true, "h terminal", "h", "term/t/shells/1", "h terminal 2", "term/t/shells/2"]);
assert.deepEqual([attached, T.layoutRec().open], [["h terminal", "h terminal 2"], ["term:t/_shell-1", "term:t/_shell-2"]]);
assert.deepEqual(names(), ["T:Ada"]);
assert.equal(texts.rcount, "1");
assert.deepEqual(texts_(shellsOf(0)), ["h terminal", "h terminal 2"]);
assert.deepEqual([head(0).className, head(0).children.length], ["teamhead", 2]);
const dot = c => { const d = c.fields.machine.children[0]; return [d.className, d.label]; };
assert.deepEqual([s1.box.children[0].children[0] === s1.fields.machine, dot(s1), s1.box.label], [true, ["mdot", "online"], "terminal on h (shell-1 in t)"]);
assert.deepEqual(texts_(s1.box.children[0]).slice(0, 2), ["h terminal", "shell-1"]);
assert.equal(ids.termaddbtn.title ?? "", "", "the header's Add member has its tooltip in the page, not from the script");
assert.ok(!texts_(s1.box).includes("Files") && !texts_(s1.box).includes("Start"));  // no member's buttons
assert.ok(s1.box.all().includes(s1.mic));
shellsOf(0).children[1].on.click();  // an entry brings its card into view
assert.deepEqual([s2.box.views, s1.box.views, attached.length], [1, 0, 2]);

// One opens through the bridge of a team there; its card comes with the snapshot that lists it, in view.
// The answer's directory is the login's home on the machine.
reply = { name: "shell-3", number: 3, cwd: "/home/me" };
await shellOpen(T.term.teams[0], new Node("button"));
assert.deepEqual([posted.pop(), T.term.homes.get("h")], [["term/t/shells", {}], "/home/me"]);
show(at(team("t", [shell(1), shell(2), shell(3)])));
const s3 = T.term.cards.get("term:t/_shell-3");
assert.deepEqual([attached.at(-1), s3.box.views, T.term.focusShell], ["h terminal 3", 1, null]);

// Layout memory: a shell card's column, place and size are kept in the record and survive a reload,
// which re-attaches every shell the host lists.
let rec = layoutReconcile(T.layoutRec(), ["team", "queue", "messages", "term:t/_shell-1", "term:t/_shell-2", "term:t/_shell-3"], () => 0);
rec.cols.push({ id: rec.next++, w: 340, cards: [] });
rec = layoutMove(rec, "term:t/_shell-2", rec.cols[1].id, 0);
rec = layoutSizeCard(rec, "term:t/_shell-2", 500);
T.layoutState.rec = null; T.layoutState.rec = layoutLoad(JSON.stringify(rec));
assert.deepEqual(T.layoutState.rec.cols[1].cards[0], { id: "term:t/_shell-2", h: 500 });
for (const c of T.term.cards.values()) c.open = false;
T.term.cards.clear(); attached.length = 0;
show(at(team("t", [shell(1), shell(2), shell(3)])));
assert.deepEqual([attached, T.layoutRec().cols[1].cards[0]], [["h terminal", "h terminal 2", "h terminal 3"], { id: "term:t/_shell-2", h: 500 }]);

// A shell that ended (exit, or closed elsewhere) takes its card and its saved place with it.
show(at(team("t", [shell(2), shell(3)])));
assert.deepEqual([T.term.cards.has("term:t/_shell-1"), T.layoutRec().open.includes("term:t/_shell-1")], [false, false]);
// Its host offline: the shells are not known; their cards go, their places stay.
show(at(team("t", [], { online: false })));
assert.deepEqual([T.term.cards.has("term:t/_shell-2"), T.layoutRec().cols[1].cards.length + Object.keys(T.layoutRec().places).length > 0,
                  T.layoutRec().open], [false, true, ["term:t/_shell-2", "term:t/_shell-3"]]);
show(at(team("t", [shell(2), shell(3)])));
assert.ok(T.term.cards.get("term:t/_shell-2").open);

// x: a busy shell asks once more ("end?", the programs named); the second click ends it with them.
const c2 = T.term.cards.get("term:t/_shell-2"), x = c2.close;
reply = { name: "shell-2", closed: false, running: ["vim"] };
await shellClose(c2);
assert.deepEqual([posted.pop(), x.textContent, x.classList.contains("armed"), T.term.cards.has(c2.id)],
                 [["term/t/shells/2/close", { force: false }], "end?", true, true]);
assert.match(c2.note.textContent, /^vim still runs in h terminal 2/);
reply = { name: "shell-2", closed: true, running: ["vim"] };
await shellClose(c2);
assert.deepEqual([posted.pop(), T.term.cards.has(c2.id), c2.open, T.layoutRec().open], [["term/t/shells/2/close", { force: true }], false, false, ["term:t/_shell-3"]]);
// The snapshots that still list it (the host publishes every 2 s) do not bring it back.
show(at(team("t", [shell(2), shell(3)])));
assert.deepEqual([T.term.cards.has(c2.id), texts_(shellsOf(0))], [false, ["h terminal 3"]]);
show(at(team("t", [shell(3)])));
assert.equal(T.term.closedShells.size, 0);
// An idle shell closes at the first click.
reply = { name: "shell-3", closed: true, running: [] };
await shellClose(T.term.cards.get("term:t/_shell-3"));
assert.deepEqual([posted.pop()[1], T.term.cards.size], [{ force: false }, 1]);

// All teams: each team's shells are its own, named after its host.
ui.topic = null;
show(at(team("t", [shell(1)]), { ...team("u", [shell(1)]), host: "g" }));
assert.deepEqual([texts_(shellsOf(0)), texts_(shellsOf(1))], [["h terminal"], ["g terminal"]]);
reply = { name: "shell-2", number: 2 };
await shellOpen(T.term.teams[1], new Node("button"));
assert.deepEqual(posted.pop(), ["term/u/shells", {}]);
const u1 = T.term.cards.get("term:u/_shell-1");
assert.deepEqual([u1.path, u1.machine, texts_(u1.box.children[0]).slice(0, 3)], ["term/u/shells/1", "g", ["g terminal", "u", "shell-1"]]);
assert.deepEqual(dot(u1), ["mdot", "online"]);
// A shell over ssh is its host's terminal, not the team's host's: the only one there, so without a number,
// with the dot of that machine's worker. It is so after a reload too: the snapshot names the host.
const far = { ...shell(2), host: "dev2" }, workers = on => ({ queue: { workers: [{ name: "dev2", online: on }] } });
for (const reload of [false, true]) {
  if (reload) { for (const c of T.term.cards.values()) c.open = false; T.term.cards.clear(); }
  show({ ...at(team("t", [far])), ...workers(true) });
  const f = T.term.cards.get("term:t/_shell-2");
  assert.deepEqual([f.name, f.machine, f.path, dot(f)], ["dev2 terminal", "dev2", "term/t/shells/2", ["mdot", "online"]]);
}
show({ ...at(team("t", [far])), ...workers(false) });
assert.deepEqual(dot(T.term.cards.get("term:t/_shell-2")), ["mdot off", "offline"]);
// Its x closes it as any other.
reply = { name: "shell-2", closed: true, running: [] };
await shellClose(T.term.cards.get("term:t/_shell-2"));
assert.deepEqual([posted.pop(), T.term.cards.has("term:t/_shell-2")], [["term/t/shells/2/close", { force: false }], false]);
// A number taken again by a shell on another machine gets a card of its own, attached anew.
show(at(team("t", [])));
show(at(team("t", [shell(1)])));
const near = T.term.cards.get("term:t/_shell-1"), n = attached.length;
show(at(team("t", [{ ...shell(1), host: "dev2" }])));
const next = T.term.cards.get("term:t/_shell-1");
assert.deepEqual([near.name, next.name, near.open, next.open, attached.slice(n)], ["h terminal", "dev2 terminal", false, true, ["dev2 terminal"]]);
// Two terminals of one machine: closing the first leaves the other, its card and its connection. Only one
// there, it has no number; another opened (it takes the free number) gives it back, so no two are named alike.
const pair = [1, 2].map(k => ({ ...shell(k), host: "dev2" })), cardNames = () => [...T.term.cards.values()].filter(c => c.shell).map(c => [c.id.slice(-1), c.name, texts_(c.box.children[0])[0]]).sort();
show(at(team("t", pair)));
assert.deepEqual(cardNames(), [["1", "dev2 terminal", "dev2 terminal"], ["2", "dev2 terminal 2", "dev2 terminal 2"]]);
const stays = T.term.cards.get("term:t/_shell-2"), before = attached.length;
reply = { name: "shell-1", closed: true, running: [] };
await shellClose(T.term.cards.get("term:t/_shell-1"));
posted.pop();
show(at(team("t", [pair[1]])));
assert.deepEqual([cardNames(), T.term.cards.get("term:t/_shell-2") === stays, stays.open], [[["2", "dev2 terminal", "dev2 terminal"]], true, true]);
show(at(team("t", pair)));
assert.deepEqual([cardNames(), attached.slice(before)], [[["1", "dev2 terminal", "dev2 terminal"], ["2", "dev2 terminal 2", "dev2 terminal 2"]], ["dev2 terminal"]]);
// A managed team with no member shown is still listed; with no shell, the list ends with the last
// member: no line after it.
ui.topic = "t";
show({ ...at({ ...team("t", []), members: [] }), roster: [] });
assert.deepEqual([head(0).children.length, shellsOf(0), teamNode(0).children.length], [2, null, 2]);
// A team that is not managed here has a heading alike.
show({ token: "k", t: 10, roster: [row("Ada")], managed: [] });
assert.equal(head(0).children.length, 2);
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_scripts_that_failed_to_load_are_loaded_again(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0], fn = n => pick(new RegExp("^(?:async )?function " + n + "\\(.*?^}", "ms"));
let down = true;
const tags = [], loads = [], timers = [], notes = [], attached = [];
const document = { createElement: tag => ({ tag, remove() { tags.splice(tags.indexOf(this), 1); } }),
  head: { append: e => { tags.push(e); loads.push(e.src || e.href); const failed = down; queueMicrotask(() => (failed ? e.onerror() : e.onload())); } } };
const setTimeout = (f, ms) => { timers.push([f, ms]); return timers.length; }, clearTimeout = () => {};
const localStorage = { getItem: () => "1", setItem: () => {} }, termWheelDetach = () => {}, termNote = (c, text, bad) => { notes.push([text, Boolean(bad)]); };
const term = { cards: new Map(), xterm: null }, qMdReady = {};
// The card is open once the scripts are there: what follows them is of no matter here.
eval([pick(/^const pageAssets = .*$/m), pick(/^const TERM_LOAD_MS = .*$/m)].join("\n").replaceAll("const ", "var ") + "\n"
  + ["loadScript", "loadXterm", "termLoadRetry", "termLoadAgain"].map(fn).join("\n") + "\n"
  + fn("termAttach").replace(/^  \/\/ Links: .*^}/ms, "  c.xt = {}; attached.push(c.id);\n}"));
const settle = () => new Promise(r => setImmediate(r));
(async () => {
  const c = { id: "term:t/ada", open: false, xt: null };
  term.cards.set(c.id, c);
  await termAttach(c);
  assert.match(notes.at(-1)[0], /^cannot load static\/xterm/);
  assert.deepEqual([tags.length, term.xterm, c.xt, timers.length, timers[0][1]], [0, null, null, 1, TERM_LOAD_MS]);
  // The server is back: the card's own next try opens it, each file asked for once more.
  down = false;
  loads.length = 0;
  timers[0][0]();
  await settle();
  assert.deepEqual([attached, c.loadFailed, loads], [[c.id], false, ["static/xterm.css", "static/xterm.js", "static/addon-fit.js", "static/addon-web-links.js"]]);
  assert.deepEqual(notes.at(-1), ["", false]);
  // A few tries only; the page's stream reconnecting starts them anew.
  const d = { id: "term:t/bob", open: false, xt: null };
  term.cards.set(d.id, d);
  pageAssets.clear(); term.xterm = null; down = true; timers.length = 0;
  await termAttach(d);
  for (let i = 0; i < timers.length; i++) { timers[i][0](); await settle(); }
  assert.deepEqual([timers.length, d.xt], [TERM_LOAD_TRIES, null]);
  down = false;
  termLoadAgain();
  await settle();
  assert.deepEqual([attached, timers.length], [[c.id, d.id], TERM_LOAD_TRIES]);
  assert.match(page, /es\.onopen = .*termLoadAgain\(\);/);
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_a_dashboard_file_link_opens_in_this_page(self) -> None:
        # In a terminal and in rendered Markdown: a new tab at the address its writer knows is another
        # origin than this page's, without its arrangements.
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const tabs = [], files = [], window = { open: url => tabs.push(url) }, location = { origin: "http://127.0.0.1:8766" };
const openMachineFile = (machine, path, line, opts) => files.push([machine, path, line, opts.opener]), openFile = () => {}, c = { id: "term:t/ada" };
eval(pick(/^const FILE_MACHINE_RE = .*$/m).replace("const", "var") + "\n" + ["parseFileRef", "parseFileHash", "urlFileRef", "mdClick"].filter(n => page.includes("\nfunction " + n + "("))
       .map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n") + "\n" + pick(/^  const openLink = .*?^  };/ms).replace("const", "var"));
const url = "http://localhost:8766/#file=dev3:%2Fw%2Flib.spec.lean#L3";
openLink(null, url);
const a = { getAttribute: () => url };
mdClick({ target: { closest: () => a }, preventDefault() {} }, { id: "file:x" });
assert.deepEqual([tabs, files], [[], [["dev3", "/w/lib.spec.lean", 3, "term:t/ada"], ["dev3", "/w/lib.spec.lean", 3, "file:x"]]]);
// Any other address is a tab of its own, a page elsewhere with such a fragment included.
for (const other of ["https://example.com/#files", "https://example.com/doc#file=dev3:/w/a", "https://example.com/?q=1#file=dev3:/w/a"]) openLink(null, other);
assert.deepEqual([tabs.length, files.length], [3, 2]);
// A hyperlink the CLI writes (OSC 8, dotted) and a URL in the text both go through it.
assert.match(page, /linkHandler: \{ activate: openLink,/);
assert.match(page, /new WebLinksAddon\.WebLinksAddon\(openLink,/);
""", str(PAGE)], check=True)

    def test_a_cards_websocket_url_is_its_path(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const location = { href: "https://box.ts.net/dash/", protocol: "https:" }, snap = { token: "k" };
eval(page.match(/^function termUrl\(.*?^}/ms)[0]);
assert.equal(termUrl("term/t/shells/2", 80, 24), "wss://box.ts.net/dash/term/t/shells/2?token=k&cols=80&rows=24");
assert.equal(termUrl("term/t/Ada", 80, 24), "wss://box.ts.net/dash/term/t/Ada?token=k&cols=80&rows=24");
assert.equal(termUrl("term/t/Ada", 80, 24, false), "wss://box.ts.net/dash/term/t/Ada?token=k&cols=80&rows=24&active=0");
""", str(PAGE)], check=True)

    def test_a_terminal_link_reattaches_by_itself(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
eval(pick(/^const TERM_IDLE_MS = .*$/m).replace("const", "var") + "\n" + pick(/^const TERM_SILENT_MS = .*$/m).replace("const", "var") + "\n" + ["terminalActive", "termActivity", "termLinkStep", "termWheelDetach", "termWheelSync", "termConnect", "termDrop", "termLink"].map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n"));
// The state machine: attached while heard from; silent past TERM_SILENT_MS, detached and dropped;
// a try after a delay that doubles, up to its cap; a message resets it; a closed card stays closed.
const S = TERM_SILENT_MS;
let l = termLinkStep({ state: "idle", tries: 0, heard: 0, at: 0 }, "connect", 0);
assert.deepEqual([l.state, l.action], ["connecting", "connect"]);
l = termLinkStep(l, "open", 100);
assert.deepEqual([l.state, l.action, l.heard], ["attached", null, 100]);
l = termLinkStep(l, "message", 5000);
assert.equal(termLinkStep(l, "tick", 5000 + S).action, null);   // heard within the window
l = termLinkStep(l, "tick", 5001 + S);                             // a half-open link: silent
assert.deepEqual([l.state, l.action, l.tries, l.at], ["detached", "drop", 1, 5001 + S + 1000]);
assert.equal(termLinkStep(l, "close", 5002 + S).state, "detached");  // the dropped socket's late close
assert.equal(termLinkStep(l, "tick", 5000 + S + 1000).action, null);
l = termLinkStep(l, "tick", 5001 + S + 1000);
assert.deepEqual([l.state, l.action], ["connecting", "connect"]);
l = termLinkStep(l, "close", 7000 + S);                              // the try failed: twice as long
assert.deepEqual([l.state, l.tries, l.at], ["detached", 2, 7000 + S + 2000]);
let t = l.at;
for (let i = 0; i < 8; i++) { l = termLinkStep(termLinkStep(l, "tick", t), "close", t); t = l.at; }
l = termLinkStep(termLinkStep(l, "tick", t), "close", t);
assert.deepEqual([l.tries, l.at - t], [11, 30000]);  // capped
t = l.at;
l = termLinkStep(termLinkStep(termLinkStep(l, "tick", t), "open", t), "message", t);
assert.deepEqual([l.state, l.tries], ["attached", 0]);
l = termLinkStep(l, "close", t);
l = termLinkStep(l, "tick", l.at);                                   // a try that hangs is dropped too
t = l.at;
l = termLinkStep(l, "tick", t + S + 1);
assert.deepEqual([l.state, l.action], ["detached", "drop"]);
l = termLinkStep(l, "user-close", t + S + 2);
assert.deepEqual([l.state, l.action], ["closed", "drop"]);
for (const ev of ["tick", "close", "open", "message"]) assert.deepEqual([termLinkStep(l, ev, t + 10 * S).state, termLinkStep(l, ev, t + 10 * S).action], ["closed", null]);
// A card's link on a fake WebSocket: output written, the heartbeat not; a close detaches it with a
// note, and the next try opens a new socket.
const sockets = [];
class WebSocket { constructor(url) { this.url = url; this.readyState = 0; sockets.push(this); } close() { this.closed = true; } }
const document = { visibilityState: "visible", hasFocus: () => true };
const term = { lastInput: Date.now() };
const termUrl = () => "ws://x", notes = [], termNote = (c, t) => notes.push(t);
const written = [], c = { active: true, topic: "t", name: "Ada", xt: { cols: 80, rows: 24, write: d => written.push([...d]) }, link: { state: "idle", tries: 0, heard: 0, at: 0 } };
termLink(c, "connect");
const ws = sockets[0];
ws.onopen(); ws.onmessage({ data: new Uint8Array([104, 105]).buffer }); ws.onmessage({ data: '{"alive":true}' });
assert.deepEqual([c.link.state, written], ["attached", [[104, 105]]]);
ws.onclose();
assert.deepEqual([c.link.state, c.ws, notes.pop().startsWith("detached")], ["detached", null, true]);
c.link.at = 0; termLink(c, "tick");
assert.equal(sockets.length, 2);
sockets[1].onopen();
assert.deepEqual([c.link.state, notes.pop()], ["attached", ""]);
ws.onmessage({ data: new Uint8Array([1]).buffer });  // the old socket is no longer heard
assert.equal(written.length, 1);
""", str(PAGE)], check=True)

    def test_mac_editing_keys_in_a_terminal(self) -> None:
        subprocess.run(["node", "-e", TERMINAL_KEYS + r"""
assert.ok(Object.values(TERM_KEYS).every(bytes => typeof bytes === "string"));
for (const [ev, expected] of cases) {
  const { c, calls } = card();
  assert.equal(termKey(c, ev, true), false, JSON.stringify(ev));
  assert.deepEqual(calls, expected, JSON.stringify(ev));
  assert.equal(ev.prevented, 1, JSON.stringify(ev));
}
// Only the exact modifier set matches; an unmapped key stays xterm.js's, including the page's Cmd-C.
for (const ev of [key("ArrowLeft", { metaKey: true, shiftKey: true }),
                  key("Enter", { metaKey: true, shiftKey: true }),
                  key("ArrowLeft", { altKey: true, ctrlKey: true }),
                  key("c", { metaKey: true }), key("x", { metaKey: true }),
                  key("a", { metaKey: true }),
                  key("ArrowUp", { metaKey: true }), key("ArrowDown", { metaKey: true }),
                  { ...key("ArrowLeft", { metaKey: true }), type: "keyup" }]) {
  const { c, calls } = card();
  assert.equal(termKey(c, ev, true), true, JSON.stringify(ev));
  assert.deepEqual(calls, [], JSON.stringify(ev));
  assert.equal(ev.prevented, 0, JSON.stringify(ev));
}
""", str(PAGE)], check=True)

    def test_mac_editing_keys_are_untouched_elsewhere(self) -> None:
        subprocess.run(["node", "-e", TERMINAL_KEYS + r"""
for (const [ev] of cases) {
  const { c, calls } = card();
  assert.equal(termKey(c, ev, false), true, JSON.stringify(ev));
  assert.deepEqual(calls, [], JSON.stringify(ev));
  assert.equal(ev.prevented, 0, JSON.stringify(ev));
}
""", str(PAGE)], check=True)

    def test_a_terminal_registers_its_key_handler_once(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const navigator = { platform: "MacIntel", userAgent: "" };
eval(pick(/^const TERM_MAC = .*$/m).replace("const ", "var ") + "\n"
     + pick(/^const TERM_IDLE_MS = .*$/m).replace("const ", "var ") + "\n"
     + "var term = { lastInput: Date.now() };\n"
     + pick(/^function terminalActive\(.*?^}/ms) + "\n"
     + "function termFit(c) { c.fit.fit(); }\n"
     + pick(/^const TERM_KEYS = \{.*?^\};/ms).replace("const ", "var ") + "\n"
     + pick(/^function termWheelDetach\(.*?^}/ms) + "\n" + pick(/^function termKey\(.*?^}/ms) + "\n" + pick(/^async function termAttach\(.*?^}/ms));
const localStorage = { getItem: () => "1", setItem: () => {} };
const termNote = () => {}, loadXterm = async () => {}, termFileLinks = () => ({}), termLinkClicks = () => {}, termLink = () => {};
const termTheme = () => ({});
const getComputedStyle = () => ({ getPropertyValue: () => "monospace" }),
      document = { body: {}, visibilityState: "visible", hasFocus: () => true };
const FitAddon = { FitAddon: class { fit() {} } }, WebLinksAddon = { WebLinksAddon: class {} };
const ResizeObserver = class { observe() {} }, setInterval = () => 1;
const terminals = [];
class Terminal {
  constructor() { this.parser = { registerOscHandler: () => {} }; this.keys = []; this.inputs = []; terminals.push(this); }
  attachCustomKeyEventHandler(f) { this.keys.push(f); }
  loadAddon() {} registerLinkProvider() {} onSelectionChange() {} open() {} focus() {}
  onData(f) { this.data = f; } onBinary() {} onResize() {}
  input(bytes, user) { this.inputs.push([bytes, user]); this.data(bytes); }
}
(async () => {
  const c = { open: false, xt: null, host: { addEventListener() {}, removeEventListener() {} }, ws: null };
  await termAttach(c); await termAttach(c);
  assert.equal(terminals.length, 1);
  assert.equal(c.xt.keys.length, 1);
  const sent = []; c.ws = { readyState: 1, send: bytes => sent.push([...bytes]) };
  const ev = { type: "keydown", key: "ArrowLeft", metaKey: true, ctrlKey: false, altKey: false, shiftKey: false,
               prevented: 0, preventDefault() { this.prevented++; } };
  assert.equal(c.xt.keys[0](ev), false);
  assert.deepEqual([c.xt.inputs, sent], [[["\x01", true]], [[1]]]);
  assert.equal(ev.prevented, 1);
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_copy_a_terminal_selection(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
eval(["termCopyChord", "termCopySource", "termCopy"].map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n"));
(async () => {
// The chord: Cmd-C on a Mac, Ctrl-Shift-C elsewhere; Ctrl-C stays the CLI's; only the key going down.
const key = (k, mods) => ({ type: "keydown", key: k, metaKey: false, ctrlKey: false, shiftKey: false, altKey: false, ...mods });
assert.equal(termCopyChord(key("c", { metaKey: true }), true), true);
assert.equal(termCopyChord(key("c", { ctrlKey: true }), true), false);
assert.equal(termCopyChord(key("C", { ctrlKey: true, shiftKey: true }), false), true);
assert.equal(termCopyChord(key("c", { ctrlKey: true }), false), false);
assert.equal(termCopyChord(key("c", { metaKey: true }), false), false);
assert.equal(termCopyChord(key("c", { metaKey: true, altKey: true }), true), false);
assert.equal(termCopyChord({ ...key("c", { metaKey: true }), type: "keyup" }, true), false);
// The source: the focused card with a selection, else the one selected last, whatever the focus;
// none while a field has the focus or the page has its own text selection.
const card = sel => { const box = { kids: new Set(), contains: n => box.kids.has(n) }; return { box, xt: { hasSelection: () => sel } }; };
const a = card(true), b = card(true), none = card(false), inA = { tagName: "TEXTAREA" }, body = { tagName: "BODY" };
a.box.kids.add(inA);
assert.equal(termCopySource([a, b], inA, b, ""), a);
assert.equal(termCopySource([a, b], body, b, ""), b);
assert.equal(termCopySource([a, b], null, b, ""), b);
assert.equal(termCopySource([a, none], body, none, ""), null);  // the last one's selection is gone
assert.equal(termCopySource([a, b], { tagName: "INPUT" }, b, ""), null);
assert.equal(termCopySource([a, b], body, b, "some page text"), null);
assert.equal(termCopySource([{ ...a, xt: null }], inA, a, ""), null);  // a closed card
// The copy: through the Clipboard API where the page has it, else the fallback within the event;
// the fallback too when the API refuses.
const copied = [], fallback = t => copied.push("field:" + t);
const api = { writeText: t => { copied.push("api:" + t); return Promise.resolve(); } };
assert.equal(termCopy("x", api, fallback), "clipboard");
assert.equal(termCopy("y", null, fallback), "fallback");
assert.equal(termCopy("z", {}, fallback), "fallback");
assert.equal(termCopy("w", { writeText: () => Promise.reject(new Error("denied")) }, fallback), "clipboard");
await new Promise(r => setTimeout(r, 0));
assert.deepEqual(copied, ["api:x", "field:y", "field:z", "field:w"]);
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_osc52_copy_parser(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
eval(pick(/^const TERM_OSC52_MAX_BYTES = .*$/m).replace("const ", "var ") + "\n" + pick(/^function termOsc52\(.*?^}/ms));
// Clipboard selections can be empty or combined; the payload is base64-encoded UTF-8.
assert.equal(termOsc52("c;aGVsbG8="), "hello");
assert.equal(termOsc52(";aGVsbG8="), "hello");
assert.equal(termOsc52("cps;" + Buffer.from("Grüße, 世界").toString("base64")), "Grüße, 世界");
assert.equal(termOsc52("c;"), "");
// A query is not a copy and is never answered; malformed and oversized data are ignored.
assert.equal(termOsc52("c;?"), null);
assert.equal(termOsc52("aGVsbG8="), null);
assert.equal(termOsc52("c;not base64!"), null);
assert.equal(termOsc52("c;YQ==="), null);
assert.equal(termOsc52("c;/w=="), null);  // invalid UTF-8
assert.equal(termOsc52("c;" + Buffer.alloc(TERM_OSC52_MAX_BYTES + 1).toString("base64")), null);
""", str(PAGE)], check=True)

    def test_osc52_copy_is_retried_after_browser_refusal(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const window = { isSecureContext: true };
const writes = [];
const navigator = { clipboard: { writeText: t => { writes.push(t); return Promise.reject(new Error("denied")); } } };
const termCopyField = () => false;
const termNote = (c, text) => { c.note.textContent = text; };
let nextTimer = 0;
const timers = new Map();
const setTimeout = (f, ms) => { timers.set(++nextTimer, f); return nextTimer; };
const clearTimeout = id => timers.delete(id);
eval(pick(/^const TERM_COPY_BLOCKED = .*$/m).replace("const ", "var ") + "\n"
     + ["termCopy", "termClearHeldCopy", "termHoldCopy", "termCardCopy", "termRetryCopy"]
       .map(n => pick(new RegExp("^function " + n + "\\(.*?^}", "ms"))).join("\n"));
const c = { note: { textContent: "" }, heldCopy: null, copyAttempt: 0, copyTimer: null, copyNote: false };
(async () => {
termCardCopy(c, "hello");
await new Promise(r => setImmediate(r));
assert.equal(c.heldCopy, "hello");
assert.equal(c.note.textContent, TERM_COPY_BLOCKED);
assert.equal(timers.size, 1);
// The next gesture retries the held text; success clears the note and cancels its timeout.
navigator.clipboard.writeText = t => { writes.push("retry:" + t); return Promise.resolve(); };
termRetryCopy(c);
await new Promise(r => setImmediate(r));
assert.equal(c.heldCopy, null);
assert.equal(c.note.textContent, "");
assert.equal(timers.size, 0);
assert.deepEqual(writes, ["hello", "retry:hello"]);
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_tmux_sends_its_copies_but_takes_no_clipboard_from_a_program(self) -> None:
        conf = (PAGE.parents[2] / "dasteam/managed/tmux.conf").read_text()
        values = [ln.split()[-1] for ln in conf.splitlines() if ln.startswith("set -s set-clipboard ")]
        self.assertEqual(values, ["external"])  # `on` would also pass a program's OSC 52 on to the page
        self.assertNotIn("set -g mouse on", conf)

    def test_wheel_scroll_lines_helper_and_codex_only_attach(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const start = page.indexOf("const TERM_WHEEL_PX");
const end = page.indexOf("function termKey(", start);
eval(page.slice(start, end).replace(/const /g, "var "));

// Zero delta is a no-op and preserves accumulator.
assert.deepEqual(termWheelLines({ deltaY: 0, deltaMode: 0 }, 24, 0.5), { lines: 0, acc: 0.5 });

// Pixel mode (deltaMode 0) accumulates fractional deltas.
let r = termWheelLines({ deltaY: -10, deltaMode: 0 }, 24, 0);
assert.equal(r.lines, 0);
r = termWheelLines({ deltaY: -15, deltaMode: 0 }, 24, r.acc);
assert.equal(r.lines, -1);
assert.ok(r.acc < 0 && r.acc > -1);

// Line mode (deltaMode 1).
assert.deepEqual(termWheelLines({ deltaY: -3, deltaMode: 1 }, 24, 0), { lines: -3, acc: 0 });
assert.deepEqual(termWheelLines({ deltaY: 4, deltaMode: 1 }, 24, 0), { lines: 4, acc: 0 });

// Page mode (deltaMode 2).
assert.deepEqual(termWheelLines({ deltaY: -1, deltaMode: 2 }, 30, 0), { lines: -30, acc: 0 });

// Clamping.
assert.equal(termWheelLines({ deltaY: -500, deltaMode: 1 }, 24, 0).lines, -TERM_WHEEL_MAX);
assert.equal(termWheelLines({ deltaY: 500, deltaMode: 1 }, 24, 0).lines, TERM_WHEEL_MAX);

// Wheel listener attaches ONLY for non-shell Codex cards with alternate_on === false.
function makeCard(opts) {
  const listeners = [];
  const removed = [];
  const sent = [];
  const host = {
    addEventListener(type, fn, options) { listeners.push({ type, fn, options }); },
    removeEventListener(type, fn, capture) { removed.push({ type, fn, capture }); },
  };
  return {
    c: {
      shell: !!opts.shell,
      cli: opts.cli,
      altScreen: opts.altScreen,
      xt: { rows: 24 },
      host,
      ws: { readyState: 1, send(s) { sent.push(s); } },
      onWheel: null,
      wheelAcc: 0,
    },
    listeners,
    removed,
    sent,
  };
}

for (const bad of [
  { shell: false, cli: "claude", altScreen: false },
  { shell: false, cli: "agy", altScreen: false },
  { shell: false, cli: "claude", altScreen: true },
  { shell: false, cli: "agy", altScreen: null },
  { shell: true, cli: null, altScreen: false },
  { shell: true, cli: "codex", altScreen: false },
  { shell: false, cli: "codex", altScreen: true },
  { shell: false, cli: "codex", altScreen: null },
]) {
  const { c, listeners } = makeCard(bad);
  termWheelSync(c);
  assert.equal(listeners.length, 0, "must not attach wheel listener for " + JSON.stringify(bad));
  assert.equal(c.onWheel, null);
}

const ok = makeCard({ shell: false, cli: "codex", altScreen: false });
termWheelSync(ok.c);
assert.equal(ok.listeners.length, 1);
assert.equal(ok.listeners[0].type, "wheel");
assert.deepEqual(ok.listeners[0].options, { passive: false, capture: true });
// Idempotent: second call does not attach a duplicate listener.
termWheelSync(ok.c);
assert.equal(ok.listeners.length, 1);

// Fires preventDefault/stopPropagation and sends JSON scroll control message.
let prevented = false, stopped = false;
ok.listeners[0].fn({
  deltaY: -3, deltaMode: 1,
  preventDefault() { prevented = true; },
  stopPropagation() { stopped = true; },
});
assert.equal(prevented, true);
assert.equal(stopped, true);
assert.deepEqual(ok.sent, [JSON.stringify({ scroll: -3 })]);

// Flipping altScreen to true detaches the listener.
ok.c.altScreen = true;
termWheelSync(ok.c);
assert.equal(ok.removed.length, 1);
assert.equal(ok.c.onWheel, null);
""", str(PAGE)], check=True)

    def test_tmux_alternate_on_leave_copy_mode_and_scroll(self) -> None:
        from unittest import mock
        from dasteam.managed.tmux import Tmux

        tmux = Tmux(socket="dasteam", env={}, executable="tmux")
        seen: list[tuple[str, ...]] = []
        replies: dict[tuple[str, ...], str] = {}

        def fake_run(*args: str, check: bool = True) -> Any:
            seen.append(args)
            return subprocess.CompletedProcess(list(args), 0, replies.get(args, ""), "")

        with mock.patch.object(tmux, "run", side_effect=fake_run):
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}")] = "1\n"
            self.assertIs(tmux.alternate_on("S"), True)
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}")] = "0\n"
            self.assertIs(tmux.alternate_on("S"), False)
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}")] = "\n"
            self.assertIsNone(tmux.alternate_on("S"))

            # Not in copy mode: leave_copy_mode does not send cancel.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{pane_in_mode}")] = "0\n"
            self.assertFalse(tmux.leave_copy_mode("S"))
            self.assertEqual(seen, [("display-message", "-p", "-t", "=S:", "#{pane_in_mode}")])

            # In copy mode: leave_copy_mode sends -X cancel.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{pane_in_mode}")] = "1\n"
            self.assertTrue(tmux.leave_copy_mode("S"))
            self.assertEqual(seen, [
                ("display-message", "-p", "-t", "=S:", "#{pane_in_mode}"),
                ("send-keys", "-t", "=S:", "-X", "cancel"),
            ])

            # Alternate screen: scroll skips.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")] = "1|0\n"
            self.assertFalse(tmux.scroll("S", -5))
            self.assertEqual(seen, [("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")])

            # Scroll up from normal mode enters copy-mode -e then scrolls up.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")] = "0|0\n"
            self.assertTrue(tmux.scroll("S", -5))
            self.assertEqual(seen, [
                ("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}"),
                ("copy-mode", "-e", "-t", "=S:"),
                ("send-keys", "-t", "=S:", "-X", "-N", "5", "scroll-up"),
            ])

            # Scroll up when already in copy mode does not re-enter copy-mode.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")] = "0|1\n"
            self.assertTrue(tmux.scroll("S", -3))
            self.assertEqual(seen, [
                ("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}"),
                ("send-keys", "-t", "=S:", "-X", "-N", "3", "scroll-up"),
            ])

            # Scroll down when not in copy mode is a no-op.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")] = "0|0\n"
            self.assertFalse(tmux.scroll("S", 3))
            self.assertEqual(seen, [("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")])

            # Scroll down when in copy mode scrolls down.
            seen.clear()
            replies[("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}")] = "0|1\n"
            self.assertTrue(tmux.scroll("S", 4))
            self.assertEqual(seen, [
                ("display-message", "-p", "-t", "=S:", "#{alternate_on}|#{pane_in_mode}"),
                ("send-keys", "-t", "=S:", "-X", "-N", "4", "scroll-down"),
            ])

    def test_bridge_sends_alternate_on_and_tracks_copy_mode_per_session(self) -> None:
        import json
        import tempfile
        from unittest import mock

        from dasteam.config import load_config
        from dasteam.managed import bridge as bridge_mod
        from dasteam.managed import websocket
        from dasteam.managed.tmux import Tmux

        class FakeWS:
            def __init__(self, frames: list[tuple[int, bytes]]) -> None:
                self._frames = list(frames)
                self.texts: list[str] = []

            def recv(self) -> tuple[int, bytes] | None:
                return self._frames.pop(0) if self._frames else None

            def send_binary(self, data: bytes) -> None:
                pass

            def send_text(self, text: str) -> None:
                self.texts.append(text)

            def close(self) -> None:
                pass

        fake_proc = mock.Mock()
        fake_proc.poll.return_value = 0
        fake_proc.wait.return_value = 0

        tmux = mock.Mock(spec=Tmux)
        tmux.env = {}
        tmux.has_client.return_value = False
        tmux.attach_argv.return_value = ["tmux", "attach"]
        tmux.alternate_on.return_value = False

        store = mock.Mock()
        store.managed_team.return_value = None

        with tempfile.TemporaryDirectory() as tmp:
            home = Path(tmp) / "dasteam"
            home.mkdir()
            cfg = load_config(home=home, allow_unsafe_fs=True)
            mg = mock.Mock()
            mg.tmux = tmux
            mg.topic = None
            mg.host = "h1"
            bridge = bridge_mod.Bridge(store, cfg, managed=mg, publish_host_service=False)

            def run_attach(session: str, frames: list[tuple[int, bytes]]) -> list[str]:
                ws = FakeWS(frames)
                with (
                    mock.patch.object(bridge_mod.pty, "openpty", return_value=(10, 11)),
                    mock.patch.object(bridge_mod.os, "ttyname", return_value="/dev/ttys000"),
                    mock.patch.object(bridge_mod, "set_size"),
                    mock.patch.object(bridge_mod.subprocess, "Popen", return_value=fake_proc),
                    mock.patch.object(bridge_mod.os, "read", return_value=b""),
                    mock.patch.object(bridge_mod.os, "write", side_effect=lambda fd, view: len(view)),
                    mock.patch.object(bridge_mod.os, "close"),
                    mock.patch.object(websocket, "keepalive"),
                ):
                    bridge.attach(ws, session, 80, 24)  # type: ignore[arg-type]
                return ws.texts

            # Attach sends {"alternate_on": false} when alternate_on returns False.
            tmux.alternate_on.return_value = False
            texts = run_attach("S", [
                (websocket.OP_BINARY, b"a"),
                (websocket.OP_BINARY, b"b"),
            ])
            self.assertEqual(texts, [json.dumps({"alternate_on": False})])
            tmux.leave_copy_mode.assert_not_called()

            # Attach sends {"alternate_on": true} when alternate_on returns True.
            tmux.alternate_on.return_value = True
            self.assertEqual(run_attach("S", []), [json.dumps({"alternate_on": True})])

            # Attach omits alternate_on frame when query returns None.
            tmux.alternate_on.return_value = None
            self.assertEqual(run_attach("S", []), [])

            tmux.alternate_on.return_value = False

            # Scroll up returning False (e.g. alternate screen) does not set the flag.
            tmux.scroll.return_value = False
            run_attach("S", [
                (websocket.OP_TEXT, json.dumps({"scroll": -5}).encode()),
                (websocket.OP_BINARY, b"x"),
            ])
            tmux.scroll.assert_called_with("S", -5)
            tmux.leave_copy_mode.assert_not_called()

            # A second client's scroll up sets the Bridge-level flag for that session only.
            tmux.scroll.return_value = True
            run_attach("S", [
                (websocket.OP_TEXT, json.dumps({"scroll": -3}).encode()),
            ])
            self.assertIn("S", bridge._in_copy_mode)

            # A keystroke on another session skips leave_copy_mode and keeps S's flag.
            run_attach("Other", [
                (websocket.OP_BINARY, b"k"),
            ])
            tmux.leave_copy_mode.assert_not_called()
            self.assertIn("S", bridge._in_copy_mode)

            # Client 1's first keystroke on S calls leave_copy_mode once and clears the flag;
            # subsequent keystrokes skip tmux again.
            run_attach("S", [
                (websocket.OP_BINARY, b"c"),
                (websocket.OP_BINARY, b"d"),
            ])
            tmux.leave_copy_mode.assert_called_once_with("S")
            self.assertNotIn("S", bridge._in_copy_mode)

            # Scroll down returning True does not set the flag.
            tmux.leave_copy_mode.reset_mock()
            tmux.scroll.return_value = True
            run_attach("S", [
                (websocket.OP_TEXT, json.dumps({"scroll": 4}).encode()),
                (websocket.OP_BINARY, b"e"),
            ])
            tmux.leave_copy_mode.assert_not_called()
            self.assertNotIn("S", bridge._in_copy_mode)

    def test_the_glyph_buttons_have_their_sizes(self) -> None:
        # Add member is an icon button as a terminal card's header has them (22 px high,
        # a 14 px glyph); the switch's segments are at least 28 px wide; on a phone each is 44 px, by a
        # rule that comes after the desktop's, or the desktop's would win. No word is left on them.
        page = PAGE.read_text()
        phone = page.index("  .tbtns .tview button { min-width: 44px; min-height: 38px; }\n"
                           "  .taddbtn { min-width: 44px; min-height: 44px;")
        for needle in (".taddbtn { display: inline-flex;", ".taddbtn[hidden] { display: none; }",
                       ".taddbtn .tbtn-ico { display: block; width: 14px; height: 14px;",
                       "padding: 2px 7px; min-width: 28px; min-height: 21px; }", ".tterm.hold { opacity: 0; }"):
            self.assertIn(needle, page)
            self.assertLess(page.index(needle), phone)
        # A team's heading line has its name, its counts, and (in all-teams view) its Add member button.
        self.assertIn(".teamhead > .tfold { flex: 0 1 auto;", page)
        self.assertIn(".teamhead > .taddbtn { margin-left: 0;", page)
        for gone in ("tshellbtn", "Add terminal"):
            self.assertNotIn(gone, page)
        self.assertRegex(page, r'id="termaddbtn" hidden data-open-popup="addmember" title="Add member" aria-label="Add member"><svg class="tbtn-ico"')
        for gone in ("+ Add member", "+ Terminal", 'text: "Terminal"', 'text: "Chat"'):
            self.assertNotIn(gone, page)

    def test_a_terminals_scrollbar_is_always_visible(self) -> None:
        # A scrollbar styled by the page is drawn by the page, so it does not hide until a scroll as the
        # system's overlay scrollbars do; where the engine has no styled scrollbar, the standard properties.
        page = PAGE.read_text()
        for needle in (".tterm .xterm-viewport::-webkit-scrollbar { width: 10px; }",
                       ".tterm .xterm-viewport::-webkit-scrollbar-thumb {",
                       "@supports not selector(::-webkit-scrollbar) { .tterm .xterm-viewport { scrollbar-width: thin;"):
            self.assertIn(needle, page)

    def test_the_frame_around_a_terminal_has_the_terminals_background(self) -> None:
        # The card's frame (4px padding) must not show the card colour around the terminal's `--term`.
        rule = re.search(r"^\.tterm \{([^}]*)\}", PAGE.read_text(), re.MULTILINE)
        self.assertIsNotNone(rule)
        self.assertIn("background: var(--term);", rule.group(1))

    def test_terminals_follow_the_page_theme(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
let scheme = "light";
// A palette variable holds `light-dark(day, night)`: read as a custom property it is that text, and
// only an element that uses it as a colour gets the colour in force (as `rgb(r, g, b)`).
const vars = { light: { "--bg": "#f6f7f9", "--panel": "#ffffff", "--text": "#1d2330", "--accent": "#3563e9", "--term": "#ffffff" },
               dark: { "--bg": "#0f1218", "--panel": "#171b23", "--text": "#e3e7ef", "--accent": "#7aa2ff", "--term": "#11141a" } };
const rgb = hex => "rgb(" + [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16)).join(", ") + ")";
const metas = [{ content: "" }, { content: "" }];
const document = { documentElement: { dataset: { theme: "light", palette: "default" } },
                   body: { append() {} },
                   createElement: () => ({ style: {}, dataset: {}, remove() {} }),
                   querySelectorAll: q => { assert.equal(q, 'meta[name="theme-color"]'); return metas; } };
const getComputedStyle = el => ({
  getPropertyValue: n => `light-dark(${vars.light[n]}, ${vars.dark[n]})`,
  get color() { return rgb(vars[scheme][el.style.color.match(/^var\((--[a-z]+)\)$/)[1]]); } });
const observed = [], media = [];
function MutationObserver(f) { this.observe = (node, opts) => observed.push([f, opts]); }
const matchMedia = q => ({ matches: scheme === "dark", addEventListener: (ev, f) => media.push([q, ev, f]) });
const term = { cards: new Map() };
function applyAppearance() { appearanceChanged(); }
eval(pick(/^const PALETTE_NAMES = .*$/m).replace("const", "var") + pick(/^const TERM_PALETTES = \{.*?^\};/ms).replace("const", "var")
    + ["contrastRatio", "mixColor", "selectionPair"].map(n => pick(new RegExp("^function " + n + "\\(.*?^\\}", "ms"))).join("\n")
    + pick(/^function cssColor\(name, palette = null\) \{.*?^\}/ms) + pick(/^function termTheme\(\) \{.*?^\}/ms) + pick(/^function termRetheme\(\) \{.*?^\}/ms)
     + pick(/^function updateThemeColor\(\) \{.*?^\}/ms) + pick(/^function appearanceChanged\(\) .*$/m)
     + pick(/^new MutationObserver\(appearanceChanged\).*?\n[^\n]*$/ms) + pick(/^matchMedia\("\(prefers-color-scheme: dark\)"\).*$/m)
     + pick(/^updateThemeColor\(\);$/m));
// Every palette supplies all sixteen ANSI colours and selection colours in both modes.
const ANSI = ["black", "red", "green", "yellow", "blue", "magenta", "cyan", "white", "brightBlack", "brightRed", "brightGreen", "brightYellow", "brightBlue", "brightMagenta", "brightCyan", "brightWhite"];
const OFFICIAL = {
  "rose-pine": {
    day: { selectionBackground: "#dfdad9", selectionForeground: "#575279", colors: ["#f2e9e1", "#b4637a", "#286983", "#ea9d34", "#56949f", "#907aa9", "#d7827e", "#575279", "#9893a5", "#b4637a", "#286983", "#ea9d34", "#56949f", "#907aa9", "#d7827e", "#575279"] },
    night: { selectionBackground: "#403d52", selectionForeground: "#e0def4", colors: ["#26233a", "#eb6f92", "#31748f", "#f6c177", "#9ccfd8", "#c4a7e7", "#ebbcba", "#e0def4", "#6e6a86", "#eb6f92", "#31748f", "#f6c177", "#9ccfd8", "#c4a7e7", "#ebbcba", "#e0def4"] },
  },
  dracula: {
    day: { selectionBackground: "#cfcfde", selectionForeground: "#1f1f1f", colors: ["#fffbeb", "#cb3a2a", "#14710a", "#846e15", "#644ac9", "#a3144d", "#036a96", "#1f1f1f", "#6c664b", "#d74c3d", "#198d0c", "#9e841a", "#7862d0", "#bf185a", "#047fb4", "#2c2b31"] },
    night: { selectionBackground: "#44475a", selectionForeground: "#f8f8f2", colors: ["#21222c", "#ff5555", "#50fa7b", "#f1fa8c", "#bd93f9", "#ff79c6", "#8be9fd", "#f8f8f2", "#6272a4", "#ff6e6e", "#69ff94", "#ffffa5", "#d6acff", "#ff92df", "#a4ffff", "#ffffff"] },
  },
  gruvbox: {
    day: { selectionBackground: "#bdae93", selectionForeground: "#3c3836", colors: ["#fbf1c7", "#cc241d", "#98971a", "#d79921", "#458588", "#b16286", "#689d6a", "#7c6f64", "#928374", "#9d0006", "#79740e", "#b57614", "#076678", "#8f3f71", "#427b58", "#3c3836"] },
    night: { selectionBackground: "#665c54", selectionForeground: "#ebdbb2", colors: ["#282828", "#cc241d", "#98971a", "#d79921", "#458588", "#b16286", "#689d6a", "#a89984", "#928374", "#fb4934", "#b8bb26", "#fabd2f", "#83a598", "#d3869b", "#8ec07c", "#ebdbb2"] },
  },
  everforest: {
    day: { selectionBackground: "#eaedc8", selectionForeground: "#5c6a72", colors: ["#5c6a72", "#f85552", "#8da101", "#dfa000", "#3a94c5", "#df69ba", "#35a77c", "#e6e2cc", "#5c6a72", "#f85552", "#8da101", "#dfa000", "#3a94c5", "#df69ba", "#35a77c", "#e6e2cc"] },
    night: { selectionBackground: "#543a48", selectionForeground: "#d3c6aa", colors: ["#475258", "#e67e80", "#a7c080", "#dbbc7f", "#7fbbb3", "#d699b6", "#83c092", "#d3c6aa", "#475258", "#e67e80", "#a7c080", "#dbbc7f", "#7fbbb3", "#d699b6", "#83c092", "#d3c6aa"] },
  },
  catppuccin: {
    day: { selectionBackground: "#dc8a78", selectionForeground: "#eff1f5", colors: ["#5c5f77", "#d20f39", "#40a02b", "#df8e1d", "#1e66f5", "#ea76cb", "#179299", "#acb0be", "#6c6f85", "#de293e", "#49af3d", "#eea02d", "#456eff", "#fe85d8", "#2d9fa8", "#bcc0cc"] },
    night: { selectionBackground: "#f5e0dc", selectionForeground: "#1e1e2e", colors: ["#45475a", "#f38ba8", "#a6e3a1", "#f9e2af", "#89b4fa", "#f5c2e7", "#94e2d5", "#a6adc8", "#585b70", "#f37799", "#89d88b", "#ebd391", "#74a8fc", "#f2aede", "#6bd7ca", "#bac2de"] },
  },
  "tokyo-night": {
    day: { selectionBackground: "#b7c1e3", selectionForeground: "#3760bf", colors: ["#b4b5b9", "#f52a65", "#587539", "#8c6c3e", "#2e7de9", "#9854f1", "#007197", "#6172b0", "#a1a6c5", "#ff4774", "#5c8524", "#a27629", "#358aff", "#a463ff", "#007ea8", "#3760bf"] },
    night: { selectionBackground: "#283457", selectionForeground: "#c0caf5", colors: ["#15161e", "#f7768e", "#9ece6a", "#e0af68", "#7aa2f7", "#bb9af7", "#7dcfff", "#a9b1d6", "#414868", "#ff899d", "#9fe044", "#faba4a", "#8db0ff", "#c7a9ff", "#a4daff", "#c0caf5"] },
  },
};
assert.deepEqual(PALETTE_NAMES, ["default", "solarized", "nord", "contrast", "rose-pine", "dracula", "gruvbox", "everforest", "catppuccin", "tokyo-night"]);
for (const palette of PALETTE_NAMES) for (const mode of ["day", "night"]) {
  scheme = mode === "day" ? "light" : "dark";
  Object.assign(document.documentElement.dataset, { theme: scheme, palette });
  const t = termTheme(), expected = TERM_PALETTES[palette][mode];
  assert.equal(Object.keys(expected).length, 17 + (expected.selectionForeground ? 1 : 0));
  for (const name of ANSI) assert.match(expected[name], /^#[0-9a-f]{6}$/, `${palette} ${mode} ${name}`);
  // The page colours are the ones in force, not the `light-dark(...)` text of the variable.
  assert.deepEqual([t.background, t.foreground, t.cursor, t.cursorAccent],
                   [vars[scheme]["--term"], vars[scheme]["--text"], vars[scheme]["--text"], vars[scheme]["--term"]]);
  for (const [name, colour] of Object.entries(expected))
    if (!name.startsWith("selection")) assert.equal(t[name], colour, `${palette} ${mode} ${name}`);
  // The selection drawn: the palette's selection colour with text that reads on it (selectionPair),
  // the same whether or not the terminal has the focus.
  const pair = selectionPair(expected.selectionBackground, t.foreground, t.background);
  assert.deepEqual([t.selectionBackground, t.selectionForeground, t.selectionInactiveBackground], [pair.background, pair.foreground, pair.background]);
  assert.ok(contrastRatio(t.selectionForeground, t.selectionBackground) >= 4.5, `${palette} ${mode} selection reads`);
  if (OFFICIAL[palette]) {
    const official = OFFICIAL[palette][mode];
    assert.deepEqual(ANSI.map(name => expected[name]), official.colors, `${palette} ${mode} official ANSI`);
    assert.equal(expected.selectionBackground, official.selectionBackground, `${palette} ${mode} official selection background`);
    assert.equal(expected.selectionForeground, official.selectionForeground, `${palette} ${mode} official selection foreground`);
  }
}
assert.equal(TERM_PALETTES.solarized.day.blue, "#268bd2");
assert.equal(TERM_PALETTES.nord.night.black, "#3b4252");
assert.equal(TERM_PALETTES.contrast.day.blue, "#0000cc");
assert.deepEqual(metas.map(m => m.content), ["#f6f7f9", "#f6f7f9"]);
// An open terminal follows a palette or theme change; a closed card has no terminal to retheme.
Object.assign(document.documentElement.dataset, { theme: "dark", palette: "contrast" });
const open = { xt: { options: {} } }, closed = { xt: null };
term.cards.set("a", open); term.cards.set("b", closed);
assert.deepEqual(observed[0][1], { attributes: true, attributeFilter: ["data-theme", "data-palette", "data-terminal-palette"] });
observed[0][0]();
assert.equal(open.xt.options.theme.blue, "#66a3ff");
assert.equal(metas[0].content, "#0f1218");
// With no forced theme, both the terminal and the browser chrome follow the system.
document.documentElement.dataset.theme = "";
Object.assign(document.documentElement.dataset, { palette: "nord" });
scheme = "light";
assert.equal(termTheme().selectionBackground, "#d8dee9");
assert.equal(media[0][1], "change");
scheme = "dark"; media[0][2]();
assert.equal(open.xt.options.theme.selectionBackground, "#434c5e");
assert.equal(metas[0].content, "#0f1218");
""", str(PAGE)], check=True)

    def test_file_paths_in_the_output_are_links(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const opened = [];
const openFile = (c, path, at, opts) => { assert.equal(opts.asOf, "now"); opened.push([path, at]); };
eval(pick(/^const TERM_PATH_RE = .*$/m) + pick(/^const termIsPath = .*$/m) + pick(/^function termRowContinues\(buf, cols, i\) \{.*?^\}/ms) + pick(/^function termJoinedRows\(buf, cols, y\) \{.*?^\}/ms) + pick(/^function termFileLinks\(c\) \{.*?^\}/ms));
function links(text) {
  const c = { xt: { buffer: { active: { getLine: () => ({ translateToString: () => text }) } } } };
  let got; termFileLinks(c).provideLinks(3, l => { got = l || []; });
  return got.map(l => { opened.length = 0; l.activate(); return [l.text, l.range.start.x, l.range.end.x, l.range.start.y, ...opened[0]]; });
}
assert.deepEqual(links("Update(src/dasteam/tui/web.py)"), [["src/dasteam/tui/web.py", 8, 29, 3, "src/dasteam/tui/web.py", null]]);
assert.deepEqual(links("see /home/wrw/a.lean:12:3."), [["/home/wrw/a.lean:12:3", 5, 25, 3, "/home/wrw/a.lean", 12]]);
assert.deepEqual(links("read ~/x/y.md, ../up/z and README.md"),
                 [["~/x/y.md", 6, 13, 3, "~/x/y.md", null], ["../up/z", 16, 22, 3, "../up/z", null], ["README.md", 28, 36, 3, "README.md", null]]);
// A click on a link opens it on the release, and neither press nor release reaches xterm.js (which
// would report them to a CLI that turned on mouse reporting); away from a link both pass.
eval(pick(/^function termLinkClicks\(c\) \{.*?^\}/ms));
const handlers = {}, card = { overLink: null, host: { addEventListener: (k, f, capture) => { assert.equal(capture, true); handlers[k] = f; } } };
termLinkClicks(card);
const press = kind => { const ev = { button: 0, stopped: false, prevented: false, stopPropagation() { this.stopped = true; },
                                     preventDefault() { this.prevented = true; } }; handlers[kind](ev); return ev; };
let opens = 0;
card.overLink = () => opens++;
assert.deepEqual(["mousedown", "mouseup", "click"].map(k => { const e = press(k); return [e.stopped, e.prevented]; }),
                 [[true, true], [true, true], [true, true]]);
assert.equal(opens, 1);
card.overLink = null;
assert.equal(press("mousedown").stopped, false);
// Not paths: URLs (the web-links add-on's), times, host:port, numbers, abbreviations.
assert.deepEqual(links("https://github.com/wrwgs/dasteam/pull/147 at 12:17:14 on localhost:8767, v1.2, e.g. this"), []);
// A long path that runs onto further rows is one link on each of them, hard-wrapped (a CLI breaks it
// and indents) or soft-wrapped by the terminal.
function rows(cols, texts, wrapped = []) {
  const lines = texts.map((t, i) => ({ isWrapped: wrapped.includes(i), translateToString: () => t }));
  const c = { xt: { cols, buffer: { active: { getLine: i => lines[i] } } } };
  return y => { let got; termFileLinks(c).provideLinks(y, l => { got = l || []; });
                return got.map(l => [l.text, l.range.start.x, l.range.start.y, l.range.end.x, l.range.end.y]); };
}
const whole = "/w/scratch/slab561/verex/examples/slab/upstream/lib.rs";
const cut = rows(40, ["  " + whole.slice(0, 38), "  " + whole.slice(38)]);
for (const y of [1, 2]) assert.deepEqual(cut(y), [[whole, 3, 1, whole.length - 38 + 2, 2]]);
const soft = rows(38, [whole.slice(0, 38), whole.slice(38)], [1]);
for (const y of [1, 2]) assert.deepEqual(soft(y), [[whole, 1, 1, whole.length - 38, 2]]);
// Not joined: a row that is not full, and a complete file name at the edge before prose.
assert.deepEqual(rows(80, ["see /w/a/upstre", "am"])(1), [["/w/a/upstre", 5, 1, 15, 1]]);
assert.deepEqual(rows(20, ["edited /w/a/file.rs", "and more"])(1), [["/w/a/file.rs", 8, 1, 19, 1]]);
""", str(PAGE)], check=True)

    def test_markdown_marks_lines_anchors_tasks_and_highlights(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const fs = require("node:fs"), path = require("node:path");
const page = fs.readFileSync(process.argv[1], "utf8"), stat = path.join(path.dirname(process.argv[1]), "static");
const pick = re => page.match(re)[0];
global.window = global;
const markdownit = require(path.join(stat, "markdown-it.js")), hljs = require(path.join(stat, "highlight.js"));
eval(pick(/^function mdMark\(state\) \{.*?^\}/ms) + pick(/^function HL_LEAN\(hljs\) \{.*?^\}/ms) + pick(/^function HL_MOVE\(hljs\) \{.*?^\}/ms));
hljs.registerLanguage("lean", HL_LEAN); hljs.registerLanguage("move", HL_MOVE);
const md = markdownit({ html: true, linkify: true, highlight: (code, lang) => hljs.getLanguage(lang) ? hljs.highlight(code, { language: lang }).value : "" });
md.core.ruler.push("dasteam", mdMark);
const html = md.render("# Queue: design\n\ntext\n\n## Queue: design\n\n- [ ] open\n- [x] done\n\n```lean\ntheorem t : True := by trivial -- ok\n```\n\n```move\nfun f(x: u64): u64 { x }\n```\n");
assert.match(html, /<h1 data-line="1" id="md-queue-design">/);
assert.match(html, /<h2 data-line="5" id="md-queue-design-1">/);  // GitHub's numbering of repeated anchors
assert.match(html, /<p data-line="3">text/);
assert.match(html, /<li data-line="7"><input type="checkbox" disabled> open/);
assert.match(html, /<li data-line="8"><input type="checkbox" disabled checked> done/);
assert.match(html, /<code data-line="10" class="language-lean"><span class="hljs-keyword">theorem<\/span>/);
assert.match(html, /<span class="hljs-comment">-- ok<\/span>/);
assert.match(html, /<span class="hljs-keyword">fun<\/span> f\(x: <span class="hljs-built_in">u64<\/span>/);
// The line view: a file's language by its extension or name; highlighted lines stand alone.
const { fileLang, hlSplit } = eval("(() => {" + pick(/^const fileLangHint = .*$/m) + pick(/^const fileLang = .*$/m)
                                  + pick(/^function hlSplit\(html\) \{.*?^\}/ms) + "; return { fileLang, hlSplit }; })()");
assert.deepEqual(["/a/b.py", "/a/c.YAML", "/a/d.yml", "/a/Makefile", "/a/e.lean", "/a/f.move", "/a/g.unknownext", "/a/README"].map(p => fileLang(hljs, p)),
                 ["py", "yaml", "yml", "makefile", "lean", "move", null, null]);
const lines = hlSplit(hljs.highlight("s = (\n  1)\n", { language: "python" }).value);  // a span across lines
const ml = hlSplit(hljs.highlight("/* a\nb */ x", { language: "javascript" }).value);
assert.deepEqual(ml, ['<span class="hljs-comment">/* a</span>', '<span class="hljs-comment">b */</span> x']);
assert.equal(lines.length, 3);
// A link in a document is taken from the document's directory.
eval(pick(/^const fileDir = .*$/m) + pick(/^function fileResolve\([^)]*\) \{.*?^\}/ms));
assert.equal(fileResolve("b.md", "/w/docs/design/a.md"), "/w/docs/design/b.md");
assert.equal(fileResolve("../queue.md", "/w/docs/design/a.md"), "/w/docs/queue.md");
assert.equal(fileResolve("./img/x.png", "/w/docs/design/a.md"), "/w/docs/design/img/x.png");
assert.equal(fileResolve("/etc/hosts", "/w/docs/design/a.md"), "/etc/hosts");
assert.equal(fileResolve("~/notes.md", "/w/docs/design/a.md"), "~/notes.md");
""", str(PAGE)], check=True)

    def test_file_edit_reason_shown_where_edit_would_be(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

// The reason sits in the file card header right beside Edit, not inside .fileinfo.
const makeNode = (tag = "div") => {
  const classes = new Set();
  return {
    tag, hidden: false, disabled: false, textContent: "", title: "", scrollTop: 0, scrollLeft: 0, children: [],
    classes, attrs: {}, dataset: {}, on: {},
    classList: { toggle(k, on) { on ? classes.add(k) : classes.delete(k); }, contains: k => classes.has(k) },
    setAttribute(k, v) { this.attrs[k] = String(v); },
    addEventListener(k, f) { (this.on[k] ||= []).push(f); },
    replaceChildren(...kids) { this.children = kids.flat().filter(x => x != null); },
    scrollIntoView() {}, focus() {},
  };
};
const el = (tag, attrs = {}, ...kids) => {
  const n = makeNode(tag);
  n.className = attrs.class || "";
  for (const c of n.className.split(/\s+/).filter(Boolean)) n.classes.add(c);
  if (attrs.text !== undefined) n.textContent = String(attrs.text);
  n.children = kids.flat().filter(k => k != null);
  return n;
};
const HL_MAX = 0, fileLangHint = () => null, loadMarkdown = async () => ({}), mdRender = () => makeNode("div");
const fileStartEdit = () => {}, fileSave = () => {}, fileEndEdit = () => {}, fileToggleMode = () => {}, openDir = () => {}, fileCardClose = () => {}, fileCardMarkActive = () => {};
eval(pick(/^const isMarkdown = .*$/m) + "\n" + pick(/^const isImage = .*$/m) + "\n" + pick(/^const fileChanged = .*$/m) + "\n"
     + fn("cardGlyph") + "\n" + fn("createFileCard") + "\n" + fn("fileUpdateInfo") + "\n"
     + fn("fileEditReason") + "\n" + fn("fileEditControls") + "\n" + fn("renderFile")
     + "\nglobalThis.F = { createFileCard, fileEditReason, fileEditControls, renderFile };");

const fc = F.createFileCard("file:term:t/Ada:/w/note.txt", { topic: "t", name: "Ada" });
const h2Kids = fc.box.children[0].children;
const filesIdx = h2Kids.indexOf(fc.els.files);
const editIdx = h2Kids.indexOf(fc.els.edit);
const reasonIdx = h2Kids.indexOf(fc.els.editReason);
const actionsIdx = h2Kids.indexOf(fc.els.actions);
const closeIdx = h2Kids.indexOf(fc.els.close);
assert.ok(filesIdx > 0 && editIdx > filesIdx && reasonIdx === editIdx + 1 && actionsIdx > reasonIdx && closeIdx > actionsIdx,
          "fileeditreason must sit in the Edit button slot of .fcard > h2");

(async () => {
  // 1. Editable source file: Edit is shown, reason is hidden.
  Object.assign(fc, { kind: "file", path: "/w/note.txt", text: "a\nb\n", mode: "source", edit: null, at: null,
                      res: { path: "/w/note.txt", text: "a\nb\n", size: 4, truncated: false, version: "v1" } });
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, false);
  assert.equal(fc.els.editReason.hidden, true);
  assert.equal(fc.els.editReason.textContent, "");

  // 2. Uneditable file outside cwd and scratch: Edit hidden, reason visible where Edit would be, not in .fileinfo.
  const err = "/etc/hosts is outside the member's working directory or scratch folder";
  Object.assign(fc, { kind: "file", path: "/etc/hosts", text: "127.0.0.1 localhost\n", mode: "source", edit: null, at: 1,
                      res: { path: "/etc/hosts", text: "127.0.0.1 localhost\n", size: 20, truncated: false, edit_error: err } });
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, true);
  assert.equal(fc.els.editReason.hidden, false);
  assert.equal(fc.els.editReason.textContent, "Read-only: outside the member's working directory or scratch folder");
  assert.equal(fc.els.editReason.title, err);
  assert.equal(fc.els.info.textContent, "1 line · line 1");
  assert.ok(!fc.els.info.textContent.includes("outside"), "edit_error must not be buried/duplicated in .fileinfo");

  // 3. Uneditable Markdown file shows the reason in rendered mode too, and still in source mode.
  const mdErr = "/other/plan.md is outside the member's working directory or scratch folder";
  Object.assign(fc, { kind: "file", path: "/other/plan.md", text: "# Plan\n", mode: "rendered", edit: null, at: null,
                      res: { path: "/other/plan.md", text: "# Plan\n", size: 7, truncated: false, edit_error: mdErr } });
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, true);
  assert.equal(fc.els.editReason.hidden, false);
  assert.equal(fc.els.editReason.textContent, "Read-only: outside the member's working directory or scratch folder");
  fc.mode = "source";
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, true);
  assert.equal(fc.els.editReason.hidden, false);

  // 4. Editable Markdown file: no false reason in rendered mode, Edit visible in source mode.
  Object.assign(fc, { kind: "file", path: "/scratch/plan.md", text: "# Plan\n", mode: "rendered", edit: null, at: null,
                      res: { path: "/scratch/plan.md", text: "# Plan\n", size: 7, truncated: false, version: "v2" } });
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, true);
  assert.equal(fc.els.editReason.hidden, true);
  fc.mode = "source";
  await F.renderFile(fc);
  assert.equal(fc.els.edit.hidden, false);
  assert.equal(fc.els.editReason.hidden, true);

  // 5. Non-path reason ([web] as unset) stays verbatim.
  Object.assign(fc, { kind: "file", path: "/w/note.txt", text: "hi\n", mode: "source", edit: null, at: null,
                      res: { path: "/w/note.txt", text: "hi\n", size: 3, truncated: false, edit_error: "Set [web] as to edit files" } });
  await F.renderFile(fc);
  assert.equal(fc.els.editReason.hidden, false);
  assert.equal(fc.els.editReason.textContent, "Set [web] as to edit files");
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)

    def test_file_viewer_auto_refreshes_while_visible_preserving_scroll_and_edits(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern: " + re);
  return m[0];
};
const fn = name => pick(new RegExp("^(?:async )?function " + name + "\\(.*?^}", "ms"));

// Minimal DOM supporting scrollTop/scrollLeft, textarea value, status banner, buttons, and visibilityState.
class Node {
  constructor(tag, id = "") {
    this.tag = tag; this.id = id; this.hidden = false; this.disabled = false; this.readOnly = false;
    this.textContent = ""; this.innerHTML = ""; this.title = ""; this.value = ""; this.className = "";
    this.scrollTop = 0; this.scrollLeft = 0; this.children = []; this.on = {}; this.focused = 0;
    this.attrs = {}; this.dataset = {};
    this.classes = new Set();
    const classes = this.classes;
    this.classList = {
      toggle(k, on) { on ? classes.add(k) : classes.delete(k); },
      contains(k) { return classes.has(k); },
      add(k) { classes.add(k); },
      remove(k) { classes.delete(k); },
    };
  }
  get firstChild() { return this.children[0] || null; }
  setAttribute(k, v) { this.attrs[k] = String(v); }
  replaceChildren(...kids) {
    if (this.classes.has("filebody")) bodyReplaces.set(this, (bodyReplaces.get(this) || 0) + 1);
    this.children = kids.flat().filter(x => x != null);
    for (const k of this.children) k.parentNode = this;
  }
  replaceWith(next) {
    if (!this.parentNode) return;
    const i = this.parentNode.children.indexOf(this);
    if (i >= 0) { this.parentNode.children[i] = next; next.parentNode = this.parentNode; }
  }
  addEventListener(k, f) { (this.on[k] ||= []).push(f); }
  focus() { this.focused++; }
  select() {}
  remove() {}
  scrollIntoView() { this.scrolledIntoView = true; }
  querySelectorAll() { return []; }
  all() { return [this, ...this.children.flatMap(c => (typeof c === "object" && c.all ? c.all() : []))]; }
}
const bodyReplaces = new Map();
const stored = {};
const localStorage = { getItem: k => stored[k] ?? null, setItem: (k, v) => { stored[k] = String(v); } };
const document = { activeElement: null, visibilityState: "visible" };
const window = { confirm: () => true, addEventListener: () => {} };
const navigator = { clipboard: { writeText: async () => {} } };
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); attrs = attrs || {};
  n.className = attrs.class || "";
  for (const c of n.className.split(/\s+/).filter(Boolean)) n.classes.add(c);
  n.textContent = attrs.text || ""; n.title = attrs.title || "";
  if (attrs.hidden) n.hidden = true;
  for (const [k, v] of Object.entries(attrs)) if (k.startsWith("on")) n.addEventListener(k.slice(2), v);
  n.children = kids.flat().filter(k => k != null && typeof k === "object");
  for (const k of n.children) k.parentNode = n;
  return n;
};
const snap = { token: "tok" };
const HL_MAX = 0, fileLangHint = () => null, loadHighlight = async () => ({});
const loadMarkdown = async () => ({ render: t => t });
const mdRender = (_lib, text) => el("div", { class: "mdview", text: "MD:" + text });
const mdAnchor = () => {}, mdJump = () => {};
const layoutApply = () => {}, layoutLeave = r => r, layoutRename = r => r, layoutUpdate = () => {};
const term = { cards: new Map() };

// Controlled timers.
let nextTimer = 0;
const timers = new Map();
const setTimeout = (f, ms) => { const id = ++nextTimer; timers.set(id, { f, ms }); return id; };
const clearTimeout = id => { timers.delete(id); };
const fireTimer = async id => {
  const targetId = id ?? (assert.equal(timers.size, 1, "expected exactly one scheduled poll timer"), [...timers.keys()][0]);
  const t = timers.get(targetId);
  assert.ok(t);
  timers.delete(targetId);
  await t.f();
};

// Controlled fake bridge/dashboard responses per path.
const disk = new Map();
const fetchLog = [];
let nextError = null;
let holdFetch = null;
const fetch = async (url, init = {}) => {
  const headers = init.headers || {};
  const u = new URL("http://localhost/" + url);
  const path = u.searchParams.get("path");
  const inm = headers["If-None-Match"] || null;
  fetchLog.push({ method: init.method || "GET", path, inm, token: headers["X-Dasteam-Token"] });
  if (holdFetch) {
    const p = holdFetch;
    holdFetch = null;
    await p;
  }
  if (nextError) {
    const err = nextError;
    nextError = null;
    return { ok: false, status: err.status, statusText: err.message, headers: { get: () => null }, json: async () => ({ error: err.message }) };
  }
  const entry = disk.get(path);
  if (!entry) {
    return { ok: false, status: 404, statusText: "Not Found", headers: { get: () => null }, json: async () => ({ error: "no such file" }) };
  }
  if (inm && entry.etag && inm === entry.etag) {
    return { ok: false, status: 304, statusText: "Not Modified", headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
             json: async () => { throw new Error("304 has no body"); } };
  }
  const payload = { path, size: entry.text.length, truncated: false, text: entry.text };
  if (entry.version) payload.version = entry.version;
  if (entry.edit_error) payload.edit_error = entry.edit_error;
  return { ok: true, status: 200, statusText: "OK", headers: { get: k => k.toLowerCase() === "etag" ? entry.etag : null },
           json: async () => payload };
};

// Verify visibilitychange wires fileVisibilityChanged in the page.
assert.match(page, /document\.addEventListener\("visibilitychange",\s*\(\)\s*=>\s*\{[^}]*fileVisibilityChanged\(\)/ms,
             "visibilitychange listener must call fileVisibilityChanged()");

eval(
  pick(/^const FILE_POLL_MS = .*$/m) + "\n"
  + pick(/^const FILE_CARDS_STORAGE_KEY = .*$/m) + "\n"
  + pick(/^const fileCards = .*$/m) + "\n"
  + pick(/^const fileState = .*$/m) + "\n"
  + pick(/^const isMarkdown = .*$/m) + "\n" + pick(/^const isImage = .*$/m) + "\n"
  + pick(/^const fileDir = .*$/m) + "\n"
  + pick(/^const fileRoute = .*$/m) + "\n"
  + pick(/^const fileChanged = .*$/m) + "\n"
  + pick(/^const fileAnyChanged = .*$/m) + "\n"
  + pick(/^const FILE_CONFLICT_MESSAGE = .*$/m) + "\n"
  + ["fileNormalizePath", "fileCardKey", "fileSourceSpec", "fileSerializeCards", "filePersist",
     "fileCardMarkActive", "fileFocusCard", "fileApplyLine", "cardGlyph", "createFileCard", "fileCardClose",
     "fileFindOpen", "fileRekeyCard", "fileAsOf", "fileFetch", "fileSameResponse", "fileShouldPoll", "filePollStop",
     "filePollSchedule", "fileConflictActions", "fileUpdateInfo", "fileSetDiskNotice", "filePollNow",
     "fileVisibilityChanged", "fileReveal", "openFile", "renderFile", "fileCanLeave", "fileEditReason", "fileEditControls",
     "fileStartEdit", "fileEndEdit", "fileEditStatus", "fileCopyEdit", "fileSave"].map(fn).join("\n")
  + "\nglobalThis.V = { FILE_POLL_MS, fileCards, openFile, fileCardClose, filePollNow, fileVisibilityChanged, fileStartEdit, fileEndEdit, fileSave, fileEditControls, fileChanged };"
);

const card = { topic: "demo", name: "Ada", id: "term:demo/ada", open: true, xt: { focus() {} } };

(async () => {
  // 1. Rendered Markdown: unchanged poll sends If-None-Match -> 304 (no DOM replace); disk change updates in place & keeps scroll.
  disk.set("/w/doc.md", { text: "# One\n\nline 2\n", version: "v1", etag: '"e1"' });
  const fcDoc = await V.openFile(card, "/w/doc.md", null);
  assert.equal(fcDoc.mode, "rendered");
  assert.equal(fcDoc.els.body.children[0].textContent, "MD:# One\n\nline 2\n");
  assert.equal(timers.size, 1);
  assert.ok(V.FILE_POLL_MS >= 1000 && V.FILE_POLL_MS <= 5000, "poll interval should be a few seconds");

  fcDoc.els.body.scrollTop = 320;
  fcDoc.els.body.scrollLeft = 12;
  const replacesBefore304 = bodyReplaces.get(fcDoc.els.body) || 0;
  await fireTimer(fcDoc.pollTimer);
  assert.equal(fetchLog.at(-1).inm, '"e1"', "poll must send If-None-Match");
  assert.equal(bodyReplaces.get(fcDoc.els.body), replacesBefore304, "304 unchanged must not re-render DOM");
  assert.deepEqual([fcDoc.els.body.scrollTop, fcDoc.els.body.scrollLeft], [320, 12]);

  disk.set("/w/doc.md", { text: "# Two\n\nupdated\nmore\n", version: "v2", etag: '"e2"' });
  await fireTimer(fcDoc.pollTimer);
  assert.equal(fcDoc.els.body.children[0].textContent, "MD:# Two\n\nupdated\nmore\n");
  assert.equal(fcDoc.res.version, "v2");
  assert.equal(fcDoc.els.info.textContent, "4 lines");
  assert.deepEqual([fcDoc.els.body.scrollTop, fcDoc.els.body.scrollLeft], [320, 12],
                   "rendered refresh must preserve scrollTop and scrollLeft");
  V.fileCardClose(fcDoc);
  assert.equal(timers.size, 0);

  // 2. Source mode on a read-only plain text file (no `version`): auto-refreshes and preserves scroll.
  disk.set("/outside/log.txt", { text: "a\nb\n", edit_error: "/outside/log.txt is outside the member's working directory", etag: '"ro1"' });
  const fcLog = await V.openFile(card, "/outside/log.txt", null);
  assert.equal(fcLog.mode, "source");
  fcLog.els.body.scrollTop = 210;
  fcLog.els.body.scrollLeft = 45;
  const roReplaces = bodyReplaces.get(fcLog.els.body) || 0;
  await fireTimer(fcLog.pollTimer);
  assert.equal(bodyReplaces.get(fcLog.els.body), roReplaces, "read-only unchanged 304 must not re-render");
  disk.set("/outside/log.txt", { text: "a\nb\nc\n", edit_error: "/outside/log.txt is outside the member's working directory", etag: '"ro2"' });
  await fireTimer(fcLog.pollTimer);
  assert.equal(fcLog.els.info.textContent, "3 lines");
  assert.equal(fcLog.els.body.children[0].children.map(n => n.textContent).join(""), "a\nb\nc\n");
  assert.deepEqual([fcLog.els.body.scrollTop, fcLog.els.body.scrollLeft], [210, 45],
                   "source refresh must preserve scrollTop and scrollLeft");

  // 3. Hidden page pauses polling immediately; becoming visible triggers an immediate check.
  assert.equal(timers.size, 1);
  document.visibilityState = "hidden";
  V.fileVisibilityChanged();
  assert.equal(timers.size, 0, "hidden page must stop polling timer");
  const fetchesWhileHidden = fetchLog.length;
  await V.filePollNow(fcLog);
  assert.equal(fetchLog.length, fetchesWhileHidden, "hidden page must not poll");

  disk.set("/outside/log.txt", { text: "a\nb\nc\nd\n", edit_error: "/outside/log.txt is outside the member's working directory", etag: '"ro3"' });
  document.visibilityState = "visible";
  V.fileVisibilityChanged();
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  assert.equal(fetchLog.length, fetchesWhileHidden + 1, "becoming visible must check immediately");
  assert.equal(fcLog.els.info.textContent, "4 lines");
  assert.equal(timers.size, 1, "chained timer must resume when visible");

  // 4. Stale in-flight poll ignored when card closes; no overlapping polls.
  let release;
  holdFetch = new Promise(r => { release = r; });
  const slowPoll = fireTimer(fcLog.pollTimer);
  assert.equal(fcLog.polling, true);
  const countDuringPoll = fetchLog.length;
  await V.filePollNow(fcLog);  // must not overlap
  assert.equal(fetchLog.length, countDuringPoll, "concurrent poll must not overlap");
  V.fileCardClose(fcLog);
  disk.set("/w/other.txt", { text: "other\n", version: "o1", etag: '"oe1"' });
  const fcOther = await V.openFile(card, "/w/other.txt", null);
  disk.set("/outside/log.txt", { text: "stale-overwrite\n", etag: '"ro4"' });
  release();
  await slowPoll;
  assert.equal(fcOther.path, "/w/other.txt");
  assert.equal(fcOther.text, "other\n");
  assert.equal(V.fileCards.has(fcLog.id), false, "closed card must not revive from stale poll");

  const dispatchClick = node => { for (const f of node.on.click || []) f({ target: node, currentTarget: node }); };
  // 5. Clean edit mode (untouched): refreshes editor, header info & version cleanly, preserves scroll, stays not-dirty.
  V.fileStartEdit(fcOther);
  const edit = fcOther.edit;
  edit.editor.scrollTop = 77;
  disk.set("/w/other.txt", { text: "other-v2\nline 2\nline 3\n", version: "o2", etag: '"oe2"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit.editor.value, "other-v2\nline 2\nline 3\n");
  assert.equal(fcOther.res.version, "o2");
  assert.equal(fcOther.els.info.textContent, "3 lines", "clean edit refresh must update header line count");
  assert.equal(V.fileChanged(fcOther), false);
  assert.equal(edit.editor.scrollTop, 77);
  assert.equal(edit.status.hidden, true);

  // 6. Unsaved edits: NEVER overwrite; show disk-changed notice + actions; revert clears; Discard loads latest disk copy.
  edit.editor.value = "my unsaved draft\n";
  V.fileEditControls(fcOther);
  assert.equal(V.fileChanged(fcOther), true);
  assert.equal(fcOther.els.save.disabled, false);

  disk.set("/w/other.txt", { text: "disk-v3\n", version: "o3", etag: '"oe3"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit.editor.value, "my unsaved draft\n", "unsaved edits must NEVER be overwritten");
  assert.equal(edit.conflict, true);
  assert.equal(edit.status.hidden, false);
  assert.match(edit.status.firstChild.textContent, /changed on disk/i);
  assert.deepEqual(edit.status.children.slice(1).map(b => b.textContent), ["Reload file", "Copy changes"]);
  assert.equal(fcOther.els.save.disabled, true);
  assert.equal(fcOther.els.dirty.hidden, false);

  // Unchanged poll while conflicted sends the latest disk ETag (304) and does not churn status.
  await fireTimer(fcOther.pollTimer);
  assert.equal(fetchLog.at(-1).inm, '"oe3"');
  assert.equal(edit.editor.value, "my unsaved draft\n");

  // Disk reverts back to the user's base version (o2): notice clears and Save re-enables, draft intact.
  disk.set("/w/other.txt", { text: "other-v2\nline 2\nline 3\n", version: "o2", etag: '"oe2"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit.editor.value, "my unsaved draft\n");
  assert.equal(edit.conflict, false);
  assert.equal(edit.status.hidden, true);
  assert.equal(fcOther.els.save.disabled, false);

  // Disk changes again to v4; Discard loads fresh v4 instead of stale v2.
  disk.set("/w/other.txt", { text: "disk-v4\n", version: "o4", etag: '"oe4"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit.conflict, true);
  assert.equal(edit.editor.value, "my unsaved draft\n");
  dispatchClick(fcOther.els.discard);
  assert.equal(fcOther.text, "disk-v4\n");
  assert.equal(fcOther.res.version, "o4");
  assert.equal(fcOther.etag, '"oe4"');

  // 7. Error & deletion resilience: transient 503 keeps content; 404 keeps content with subtle notice and clears on return.
  nextError = { status: 503, message: "store busy" };
  await fireTimer(fcOther.pollTimer);
  assert.equal(fcOther.text, "disk-v4\n");
  assert.equal(fcOther.els.info.textContent, "1 line");
  assert.equal(timers.size, 1);

  disk.delete("/w/other.txt");
  await fireTimer(fcOther.pollTimer);
  assert.equal(fcOther.text, "disk-v4\n", "404 must not wipe displayed file");
  assert.match(fcOther.els.info.textContent, /removed on disk/);

  disk.set("/w/other.txt", { text: "disk-v4\n", version: "o4", etag: '"oe4"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(fcOther.els.info.textContent, "1 line", "notice clears when file returns");

  // 8. 404 while editing with unsaved edits keeps draft, shows removed notice + Copy changes without churning on repeat 404 polls, and clears if file returns.
  V.fileStartEdit(fcOther);
  const edit2 = fcOther.edit;
  edit2.editor.value = "draft while deleted\n";
  V.fileEditControls(fcOther);
  disk.delete("/w/other.txt");
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit2.editor.value, "draft while deleted\n", "404 during edit must never lose draft");
  assert.equal(edit2.status.hidden, false);
  assert.match(edit2.status.firstChild.textContent, /removed on disk/i);
  assert.deepEqual(edit2.status.children.slice(1).map(b => b.textContent), ["Copy changes"]);
  assert.equal(fcOther.els.save.disabled, true);
  const copyBtnBefore = edit2.status.children[1];
  edit2.status.firstChild.textContent = "Changes copied. Reload to see the file on disk.";
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit2.status.children[1], copyBtnBefore, "repeated 404 poll must not recreate status controls");
  assert.match(edit2.status.firstChild.textContent, /Changes copied/, "repeated 404 poll must not clobber copy confirmation");
  disk.set("/w/other.txt", { text: "disk-v4\n", version: "o4", etag: '"oe4"' });
  await fireTimer(fcOther.pollTimer);
  assert.equal(edit2.status.hidden, true);
  assert.equal(fcOther.els.save.disabled, false);
  V.fileEndEdit(fcOther);

  // 9. Discard immediately after a 409 conflict on Save (before next poll) immediately fetches the latest disk copy.
  V.fileStartEdit(fcOther);
  fcOther.edit.editor.value = "stale save attempt\n";
  V.fileEditControls(fcOther);
  disk.set("/w/other.txt", { text: "disk-v5-after-409\n", version: "o5", etag: '"oe5"' });
  nextError = { status: 409, message: "/w/other.txt changed since it was read" };
  await V.fileSave(fcOther);
  assert.equal(fcOther.edit.conflict, true);
  assert.equal(fcOther.edit.diskRes, null);
  dispatchClick(fcOther.els.discard);
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));
  assert.equal(fcOther.text, "disk-v5-after-409\n", "Discard after 409 Save must immediately refresh instead of showing stale pre-conflict text");
  assert.equal(fcOther.res.version, "o5");

  // Closing the file card stops polling completely.
  V.fileCardClose(fcOther);
  assert.equal(timers.size, 0, "closing file card must stop polling");
})().catch(e => { console.error(e); process.exit(1); });
""", str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
