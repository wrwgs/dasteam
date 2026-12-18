"""The terminals of a managed team, in its Team section: each member's roster row carries its
terminal, and the roster is keyed, so a snapshot leaves an open terminal's node where it is and it
keeps the keyboard focus while the page refreshes; a terminal takes the page's light or dark colours
and follows a change."""

from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

# The roster of a managed team on a minimal DOM: `render(snapshot)`, the team's member items
# (`items()`) and their names (`names()`, a terminal row's prefixed `T:`).
ROSTER = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
// A minimal DOM that records every move of a node that already has a parent.
const moved = [];
class Node {
  constructor(tag) { this.tag = tag; this.children = []; this.parentNode = null; this.hidden = false; this.textContent = ""; }
  get firstElementChild() { return this.children[0] || null; }
  get lastElementChild() { return this.children[this.children.length - 1] || null; }
  detach() { if (this.parentNode) { this.parentNode.children = this.parentNode.children.filter(x => x !== this); moved.push(this); } }
  append(...kids) { for (const k of kids) { k.detach(); k.parentNode = this; this.children.push(k); } }
  insertBefore(k, ref) { k.detach(); k.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; i < 0 ? this.children.push(k) : this.children.splice(i, 0, k); }
  remove() { if (this.parentNode) this.parentNode.children = this.parentNode.children.filter(x => x !== this); this.parentNode = null; }
  replaceChildren(...kids) {  // a node put back counts as moved, as the browser takes its focus
    const old = this.children; this.children = [];
    for (const k of old) { k.parentNode = null; if (kids.includes(k)) moved.push(k); }
    this.append(...kids);
  }
  setAttribute() {}
}
const ids = { roster: new Node("div"), addbody: new Node("div"), termaddbtn: new Node("button") };
const document = { getElementById: id => ids[id] || (ids[id] = new Node("x")), activeElement: null };
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); n.className = (attrs || {}).class || ""; n.textContent = (attrs || {}).text || "";
  n.append(...kids.flat().filter(k => k != null && typeof k === "object"));
  n.textContent += kids.flat().filter(k => typeof k === "string").join(""); return n;
};
let activePopup = null; const setPopup = k => { activePopup = k; };
const ui = { topic: "t", query: "", openKids: new Set(), openAsleep: new Set() };
const texts = {}, setText = (id, t) => { texts[id] = t; };
const shortModel = x => x, age = x => String(x), matches = () => true, memberCard = () => null, toggleKids = () => {}, toggleAsleep = () => {};
const rosterInTopic = r => (r.topics || []).includes(ui.topic);
const termControl = () => {}, termToggle = () => {}, openDir = () => {}, termClose = c => { c.closed = true; };
const addCard = () => ({ box: new Node("add") });
eval(pick(/^const term = .*$/m) + "\n" + pick(/^const rosterView = .*$/m) + "\n"
     + ["layoutOrder", "setChildren", "memberAsleep", "sessionText", "memberState", "memberParts", "memberStatus", "memberEntry", "managedEntry",
        "renderRoster", "termCard", "termSync"].map(fn).join("\n")
     + "\nglobalThis.T = { term, renderRoster, termSync, rosterView };");
const row = (agent, extra) => ({ agent, agent_key: agent.toLowerCase(), role: "developer", state: "listening", cli: "claude",
                                 topics: ["t"], age_s: 5, ...extra });
const member = name => ({ name, cli: "claude", role: "developer", state_known: true, session: { running: true, activity: 1 } });
const snap = (roster, members) => ({ token: "k", t: 10, roster, managed: [{ topic: "t", host: "h", online: true, members }] });
const render = s => { T.termSync(s); T.renderRoster(s); };
const items = () => ids.roster.firstElementChild.children[0].lastElementChild.children;  // the team's member items
const nameOf = li => li.children[0].tag === "div" && li.children[0].className.includes("tmember")
  ? "T:" + li.children[0].children[0].children[0].children[0].textContent : li.children[0].children[0].children[0].textContent;
const names = () => items().map(nameOf);
const columns = () => items().map(ul => ul.children.map(nameOf));  // while the team has member columns

"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestTerminalCardsPage(unittest.TestCase):
    def test_roster_rows_carry_the_terminals(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// The managed team's members are their terminal rows; a plain roster entry stays a plain row; a
// managed member that is not on the roster (never joined) gets a row too, after the others.
const roster = [row("Ada"), row("Plain"), row("Ada.sub", { parent: "ada" })];
let s = snap(roster, [member("Ada"), member("Zed")]);
render(s);
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Zed"]);
assert.equal(texts.rcount, "4");
assert.equal(ids.termaddbtn.hidden, false);
assert.equal(ids.addbody.children[0].tag, "add");
const ada = T.term.cards.get("ada"), zed = T.term.cards.get("zed");
assert.equal(items()[0].children[0], ada.box);
assert.equal(items()[2].children[0], zed.box);
// The never-joined member shows that, with its CLI; the session fields are the card's.
assert.ok(zed.main.children.some(n => n.className === "state not joined"));
assert.equal(ada.fields.sess.textContent, "running");
// The sub-agent stays folded under its parent, with no terminal of its own.
assert.equal(items()[0].children.length, 1);
assert.equal(T.term.cards.has("ada.sub"), false);

// Re-renders with an open terminal keep its node where it is: not moved, nor anything above it.
ada.open = true;
const chain = n => { const out = []; for (; n; n = n.parentNode) out.push(n); return out; };
const before = chain(ada.box);
moved.length = 0;
render(s); render(snap([...roster.map(r => ({ ...r, age_s: 9 }))], [member("Ada"), member("Zed")]));
assert.deepEqual(chain(ada.box), before);
assert.ok(!moved.some(n => before.includes(n)), "an ancestor of the open terminal moved");
assert.ok(!moved.includes(ada.body), "the open terminal moved");
assert.equal(ada.closed, undefined);
// Shown, the sub-agents are inside the row, above its terminal; the terminal does not move.
ui.openKids.add("ada");
moved.length = 0;
render(s);
const kidsAt = ada.box.children.findIndex(n => n.className === "kids");
assert.ok(kidsAt >= 0 && kidsAt < ada.box.children.indexOf(ada.body), "the sub-agents are not above the terminal");
assert.equal(items()[0].children.length, 1);
assert.ok(!moved.includes(ada.body), "the open terminal moved");
ui.openKids.delete("ada");
render(s);
assert.equal(ada.box.children.findIndex(n => n.className === "kids"), -1);

// A new member's row is inserted where it belongs; the open row stays.
moved.length = 0;
render(snap([row("Ada"), row("Bob"), row("Plain"), row("Ada.sub", { parent: "ada" })], [member("Ada"), member("Zed")]));
assert.deepEqual(names(), ["T:Ada", "Bob", "Plain", "T:Zed"]);
assert.deepEqual(chain(ada.box), before);
assert.ok(!moved.some(n => before.includes(n)));
// The never-joined member joins: its row becomes the roster's, the same terminal row.
render(snap([row("Ada"), row("Bob"), row("Plain"), row("Zed"), row("Ada.sub", { parent: "ada" })], [member("Ada"), member("Zed")]));
assert.deepEqual(names(), ["T:Ada", "Bob", "Plain", "T:Zed"]);
assert.equal(T.term.cards.get("zed"), zed);
assert.ok(zed.main.children.some(n => n.className === "state listening"));
// The Add member form stays; another team closes the terminals and leaves plain rows.
const form = ids.addbody.children[0];
render(s);
assert.equal(ids.addbody.children[0], form);
render({ ...s, managed: [] });
assert.equal(ada.closed, true);
assert.equal(ids.termaddbtn.hidden, true);
assert.deepEqual(names(), ["Ada", "Plain"]);
""", str(PAGE)], check=True)

    def test_asleep_members_fold_at_the_end_of_their_team(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// Bob's CLI exited and Cy has no session: asleep, dimmed, folded after the others. Dee's host is
// offline: not known to be asleep. A plain roster entry has no terminal and never folds.
const asleep = (name, session) => ({ name, cli: "claude", role: "developer", state_known: true, session });
const members = (bob) => [member("Ada"), bob, asleep("Cy", null), { ...member("Dee"), state_known: false }];
const exited = asleep("Bob", { running: false, exit_status: 0, activity: 1 });
const roster = [row("Ada"), row("Bob"), row("Plain")];
render(snap(roster, members(exited)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▸ 2 asleep"]);
const bob = T.term.cards.get("bob"), cy = T.term.cards.get("cy"), ada = T.term.cards.get("ada");
assert.ok(bob.box.className.split(" ").includes("asleep"));
assert.ok(cy.box.className.split(" ").includes("asleep"));
assert.ok(!ada.box.className.split(" ").includes("asleep"));
assert.ok(!T.term.cards.get("dee").box.className.split(" ").includes("asleep"));
assert.equal(texts.rcount, "5");
// Opened, the asleep rows follow the toggle, each with its Start button.
ui.openAsleep.add("t");
render(snap(roster, members(exited)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▾ 2 asleep", "T:Bob", "T:Cy"]);
const chain = n => { const out = []; for (; n; n = n.parentNode) out.push(n); return out; };
assert.ok(chain(bob.buttons.start).includes(items()[4]));
// An open terminal does not move: folded again, Bob's row stays shown, and it stays on its side
// of the fold when its CLI runs again, until its terminal closes.
bob.open = true;
const before = chain(bob.box);
moved.length = 0;
ui.openAsleep.delete("t");
render(snap(roster, members(exited)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▸ 2 asleep", "T:Bob"]);
assert.deepEqual(chain(bob.box), before);
assert.ok(!moved.some(n => before.includes(n)), "an ancestor of the open terminal moved");
const running = { ...member("Bob") };
render(snap(roster, members(running)));
assert.deepEqual(names(), ["T:Ada", "Plain", "T:Dee", "▸ 2 asleep", "T:Bob"]);
assert.deepEqual(chain(bob.box), before);
assert.ok(!bob.box.className.split(" ").includes("asleep"));
bob.open = false;
render(snap(roster, members(running)));
assert.deepEqual(names(), ["T:Ada", "T:Bob", "Plain", "T:Dee", "▸ 1 asleep"]);
""", str(PAGE)], check=True)

    def test_member_columns_while_the_team_spans(self) -> None:
        subprocess.run(["node", "-e", ROSTER + r"""
// Team spans two page columns (the layout's rosterSpan): two member columns, by team order
// alternating; each column folds its own asleep members. Eve's CLI does not run.
const stored = {}, localStorage = { setItem: (k, v) => { stored[k] = v; }, getItem: k => stored[k] ?? null };
const asleep = name => ({ ...member(name), session: null });
const team = (dee = member("Dee")) => [member("Ada"), member("Bob"), member("Cy"), dee, asleep("Eve")];
const roster = [row("Ada"), row("Bob"), row("Cy"), row("Dee"), row("Bob.sub", { parent: "bob" })];
let s = snap(roster, team());
ui.memberCols = {};  // nothing moved in this browser
T.rosterView.span = 2;
render(s);
assert.deepEqual(columns(), [["T:Ada", "T:Cy", "▸ 1 asleep"], ["T:Bob", "T:Dee"]]);
render(s = snap(roster, team(asleep("Dee"))));
assert.deepEqual(columns(), [["T:Ada", "T:Cy", "▸ 1 asleep"], ["T:Bob", "▸ 1 asleep"]]);
ui.openAsleep.add("t");
render(s);
assert.deepEqual(columns(), [["T:Ada", "T:Cy", "▾ 1 asleep", "T:Eve"], ["T:Bob", "▾ 1 asleep", "T:Dee"]]);
ui.openAsleep.delete("t");
render(s = snap(roster, team()));

// A member dragged to the other column stays there across refreshes and page loads (this browser).
let current = s;
const move = (topic, key, col) => {
  const snap = current, rosterView = T.rosterView, render = () => T.renderRoster(current);
  eval(fn("rosterMove") + "\nrosterMove(topic, key, col);");
};
move("t", "cy", 1);
assert.deepEqual(columns(), [["T:Ada", "▸ 1 asleep"], ["T:Bob", "T:Cy", "T:Dee"]]);
assert.deepEqual(JSON.parse(stored["dasteam-roster-cols"]), { t: { cy: 1 } });
render(s); render(s);
assert.deepEqual(columns(), [["T:Ada", "▸ 1 asleep"], ["T:Bob", "T:Cy", "T:Dee"]]);
ui.memberCols = {};
eval(pick(/^try \{ ui\.memberCols = .*$/m));
render(s);
assert.deepEqual(columns(), [["T:Ada", "▸ 1 asleep"], ["T:Bob", "T:Cy", "T:Dee"]]);

// An open terminal does not move when another member's row grows (Bob's sub-agents unfold, Dee's
// status gets long), nor when a new member (Abe, first in team order) shifts the alternation, which
// the closed rows follow; closed, it takes its column.
const ada = T.term.cards.get("ada");
ada.open = true;
const chain = n => { const out = []; for (; n; n = n.parentNode) out.push(n); return out; };
const before = chain(ada.box);
moved.length = 0;
ui.openKids.add("bob");
const grown = roster.map(r => r.agent === "Dee" ? { ...r, status: "x".repeat(2000) } : r);
render(s = snap([row("Abe"), ...grown], [member("Abe"), ...team()]));
assert.deepEqual(columns(), [["T:Abe", "T:Ada", "T:Bob", "T:Dee"], ["T:Cy", "▸ 1 asleep"]]);
assert.deepEqual(chain(ada.box), before);
assert.ok(!moved.some(n => before.includes(n)), "an ancestor of the open terminal moved");
ada.open = false;
render(s);
assert.deepEqual(columns(), [["T:Abe", "T:Bob", "T:Dee"], ["T:Ada", "T:Cy", "▸ 1 asleep"]]);

// One column again (a narrower page): as before, the fold at the end.
T.rosterView.span = 1;
render(s);
assert.deepEqual(names(), ["T:Abe", "T:Ada", "T:Bob", "T:Cy", "T:Dee", "▸ 1 asleep"]);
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

    def test_terminals_follow_the_page_theme(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
let scheme = "light";
const vars = { light: { "--panel": "#ffffff", "--text": "#1d2330" }, dark: { "--panel": "#171b23", "--text": "#e3e7ef" } };
const document = { documentElement: {} };
const getComputedStyle = () => ({ colorScheme: scheme, getPropertyValue: n => " " + vars[scheme][n] });
const observed = [], media = [];
function MutationObserver(f) { this.observe = (node, opts) => observed.push([f, opts]); }
const matchMedia = q => ({ addEventListener: (ev, f) => media.push([q, ev, f]) });
const term = { cards: new Map() };
eval(pick(/^const TERM_LIGHT_ANSI = \{.*?^\};/ms) + pick(/^function termTheme\(\) \{.*?^\}/ms)
     + pick(/^function termRetheme\(\) \{.*?^\}/ms) + pick(/^new MutationObserver\(termRetheme\).*$/m)
     + pick(/^matchMedia\("\(prefers-color-scheme: dark\)"\).*$/m));
// Light: the page's panel and text, darker ANSI colours.
let t = termTheme();
assert.equal(t.background, "#ffffff"); assert.equal(t.foreground, "#1d2330"); assert.equal(t.brightWhite, "#1d2330");
// Dark: the page's colours and xterm's own ANSI palette.
scheme = "dark"; t = termTheme();
assert.equal(t.background, "#171b23"); assert.equal(t.foreground, "#e3e7ef"); assert.equal(t.brightWhite, undefined);
// An open terminal follows a change of the page's theme or the system's; a closed card has none.
const open = { xt: { options: {} } }, closed = { xt: null };
term.cards.set("a", open); term.cards.set("b", closed);
assert.deepEqual(observed[0][1], { attributes: true, attributeFilter: ["data-theme"] });
scheme = "light"; observed[0][0]();
assert.equal(open.xt.options.theme.background, "#ffffff");
assert.equal(media[0][1], "change");
scheme = "dark"; media[0][2]();
assert.equal(open.xt.options.theme.background, "#171b23");
""", str(PAGE)], check=True)

    def test_file_paths_in_the_output_are_links(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const opened = [];
const openFile = (c, path, at) => opened.push([path, at]);
eval(pick(/^const TERM_PATH_RE = .*$/m) + pick(/^const termIsPath = .*$/m) + pick(/^function termFileLinks\(c\) \{.*?^\}/ms));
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
const fileView = { path: "/w/docs/design/a.md" };
eval(pick(/^const fileDir = .*$/m) + pick(/^function fileResolve\(rel\) \{.*?^\}/ms));
assert.equal(fileResolve("b.md"), "/w/docs/design/b.md");
assert.equal(fileResolve("../queue.md"), "/w/docs/queue.md");
assert.equal(fileResolve("./img/x.png"), "/w/docs/design/img/x.png");
assert.equal(fileResolve("/etc/hosts"), "/etc/hosts");
assert.equal(fileResolve("~/notes.md"), "~/notes.md");
""", str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
